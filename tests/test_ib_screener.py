"""A screener's data on IB (ib_screener.py, IBMarket's assets and snapshots; 2026-12-07): the daily bars' numbers, the
pool of market data lines (held while asked for, lines at a time, IB's 101), and the gateway answering GetAssets /
GetSnapshots over its websocket with a fake IB behind it. No IB Gateway."""
import asyncio
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import aiohttp
import pytest

from brackfast_gateway.gateway import ib
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.ib_screener import DayNumbers, LinePool, day_numbers, part_of_day, scan_request
from brackfast_gateway.ibkrio.models import Contract
from brackfast_gateway.ibkrio.models.ib import ScanRow
from brackfast_gateway.ibkrio.errors import IBKRError
from brackfast_gateway.ibkrio.models.market import BarData as IBBarData, Snapshot, TradeData
from brackfast_gateway.protocol import (
	Assets, BarData, GetAssets, GetScan, GetSnapshots, Hello, PROTOCOL_VERSION, Scan, Snapshots, Welcome,
)

from fake_ib import FakeIBKR
from test_gateway import Conn, free_port

NY = ZoneInfo("America/New_York")


def ny(day: int, hour: int, minute: int = 0) -> datetime:
	return datetime(2026, 12, day, hour, minute, tzinfo=NY).astimezone(timezone.utc)


def daily(day: int, close: float, volume: float) -> BarData:
	return BarData(datetime(2026, 12, day, tzinfo=NY).astimezone(timezone.utc), close, close, close, close, volume)


ROWS = [daily(3, 10.0, 300.0), daily(4, 11.0, 400.0)]          # Thursday, Friday; Monday the 7th is today


def test_parts_of_the_day():
	assert part_of_day(ny(7, 8)) == (ny(7, 8).astimezone(NY).date(), "pre")
	assert part_of_day(ny(7, 9, 30))[1] == "session" and part_of_day(ny(7, 16))[1] == "after"


def test_day_numbers_before_the_open_in_the_session_and_after():
	friday_end = ny(4, 16)
	assert day_numbers(ROWS, ny(7, 8)) == DayNumbers(400.0, 11.0, friday_end)          # pre-market: Friday's close
	today = [*ROWS, daily(7, 12.0, 50.0)]
	assert day_numbers(today, ny(7, 11)) == DayNumbers(400.0)                           # in the session: no close
	assert day_numbers(today, ny(7, 17)) == DayNumbers(400.0, 12.0, ny(7, 16))          # after hours: today's close
	assert day_numbers(ROWS, ny(5, 12)) == DayNumbers(400.0, 11.0, friday_end)          # Saturday
	assert day_numbers(ROWS, ny(7, 11)) == DayNumbers(400.0, 11.0, friday_end)          # a holiday: no bar today
	assert day_numbers([], ny(7, 11)) == DayNumbers()


class Line:
	"""An ibkrio DayLine for the pool: ready at once (or after ``release``), an error, its own snapshot."""

	def __init__(self, symbol, error=None, release=None):
		self.symbol, self.error, self.release = symbol, error, release
		self.closed = False
		self.ready = release is None
		self.asked = 0

	async def wait(self, timeout):
		if self.release is not None:
			await self.release.wait()
			self.ready = True
		return True

	def close(self):
		self.closed = True

	def snapshot(self):
		self.asked += 1
		if self.error is not None and self.error.code != 101:
			raise IBKRError(self.error.code, self.error.message)
		return None if self.symbol == "NONE" else f"{self.symbol.lower()}{self.asked}"


async def test_the_pool_holds_lines_so_asking_again_costs_no_request():
	opened, lines = [], {}
	clock = [0.0]

	async def open_line(symbol):
		opened.append(symbol)
		lines[symbol] = line = Line(symbol)
		return line

	pool = LinePool(open_line, hold=3, rate=1000.0, idle=60.0, clock=lambda: clock[0])
	assert await pool.get(["A", "B", "NONE", "A"]) == {"A": "a1", "B": "b1"}          # NONE: IB does not know it
	assert opened == ["A", "B", "NONE"] and pool.held == ["A", "B", "NONE"] and pool.opened == 3
	assert await pool.get(["A", "B"]) == {"A": "a2", "B": "b2"} and len(opened) == 3   # held: the stream's numbers
	# a fourth symbol: the line asked for longest ago (NONE) is closed for it
	await pool.get(["C"])
	assert pool.held == ["A", "B", "C"] and lines["NONE"].closed and len(opened) == 4
	# a request of more symbols than lines are held: none of its own closed, the rest closed after their numbers
	assert len(await pool.get(["A", "B", "C", "D", "E"])) == 5
	assert pool.held == ["A", "B", "C"] and lines["D"].closed and lines["E"].closed and len(opened) == 6
	# lines not asked for in ``idle`` are closed; a lost connection forgets them all
	clock[0] = 61.0
	await pool.get(["B"])
	assert pool.held == ["B"] and lines["A"].closed and lines["C"].closed
	pool.drop_all()
	assert pool.held == [] and lines["B"].closed
	await pool.stop()


async def test_the_pool_opens_a_symbol_once_and_at_once_lines_at_a_time():
	release = asyncio.Event()
	opened = []

	async def open_line(symbol):
		opened.append(symbol)
		return Line(symbol, release=release)

	pool = LinePool(open_line, hold=10, at_once=2, rate=1000.0)
	first = asyncio.ensure_future(pool.get(["A", "B", "C"]))
	second = asyncio.ensure_future(pool.get(["A"]))
	await asyncio.sleep(0.01)
	assert opened == ["A", "B"]                                             # two being opened; A asked twice, opened once
	release.set()
	assert sorted(await first) == ["A", "B", "C"] and await second == {"A": "a1"}
	assert opened == ["A", "B", "C"]
	await pool.stop()


async def test_a_small_request_goes_before_a_large_one():
	"""A watchlist's few symbols asked while a screen's many wait: theirs are opened next (they waited behind the
	screens' 550 symbols after a start, half a minute), also one the large request asked for too."""
	release = asyncio.Event()
	opened: list[str] = []

	async def open_line(symbol: str) -> Line:
		opened.append(symbol)
		return Line(symbol, release=release)

	pool = LinePool(open_line, hold=50, at_once=2, rate=1000.0)
	many = [f"S{n}" for n in range(8)]
	large = asyncio.ensure_future(pool.get(many))
	await asyncio.sleep(0.01)
	small = asyncio.ensure_future(pool.get(["W1", "S7", "W2"]))
	await asyncio.sleep(0.01)
	assert opened == ["S0", "S1"]
	release.set()
	assert sorted(await small) == ["S7", "W1", "W2"] and len(await large) == 8
	assert set(opened[2:5]) == {"W1", "W2", "S7"} and len(opened) == 10
	await pool.stop()


async def test_the_pool_waits_when_no_line_is_free_and_reports_errors(monkeypatch):
	from brackfast_gateway.gateway import ib_screener
	from types import SimpleNamespace as E
	monkeypatch.setattr(ib_screener, "LINES_FULL_WAIT", 0.01)
	tries = []

	async def open_line(symbol):
		tries.append(symbol)
		if symbol == "FULL" and tries.count("FULL") < 3:
			return Line(symbol, error=E(code=101, message="Max number of tickers has been reached"))
		if symbol == "BAD":
			raise ConnectionError("not connected to the gateway")
		if symbol == "ODD":
			return Line(symbol, error=E(code=354, message="Requested market data is not subscribed"))
		return Line(symbol)

	pool = LinePool(open_line, rate=1000.0)
	assert await pool.get(["FULL"]) == {"FULL": "full1"} and tries.count("FULL") == 3
	assert await pool.get(["BAD"]) == {} and isinstance(pool.error, ConnectionError)
	assert await pool.get(["ODD"]) == {} and pool.error.code == 354 and "ODD" not in pool.held
	await pool.get(["BAD"])
	assert tries.count("BAD") == 2                                          # a failed one is not held
	await pool.stop()


def snap(last: float, prev_close: float, volume: float, delayed: bool = False) -> Snapshot:
	now = datetime.now(timezone.utc)
	return Snapshot(latest_trade=TradeData(timestamp=now, price=last, size=10.0),
		daily_bar=IBBarData(timestamp=now, open=0.0, high=0.0, low=0.0, close=last, volume=volume),
		prev_daily_bar=IBBarData(timestamp=now, open=0.0, high=0.0, low=0.0, close=prev_close, volume=0.0),
		delayed=delayed)


async def LISTING(get, log=None):
	return {"AAPL": ("Apple Inc. - Common Stock", "NASDAQ", "stock"), "SPY": ("SPDR S&P 500 ETF Trust", "ARCA", "etf"),
		"ABR$D": ("Arbor Realty Trust Preferred Stock", "NYSE", "preferred"), "GONE": ("Gone Corp", "NYSE", "stock")}


def market_on(ibkr, now):
	ibkr.data.snapshots = {"AAPL": snap(12.5, 11.0, 5000.0), "SPY": snap(700.0, 690.0, 9000.0)}
	day = lambda d, c, v: SimpleNamespace(timestamp=datetime(2026, 12, d, tzinfo=NY).astimezone(timezone.utc),
		open=c, high=c, low=c, close=c, volume=v)
	ibkr.data.bars = {"AAPL": [day(3, 10.0, 300.0), day(4, 11.0, 400.0)], "SPY": [day(4, 690.0, 7000.0)]}
	return ib.IBMarket(ib.IBSource(ibkr=ibkr), directory=LISTING, clock=lambda: now)


async def test_assets_from_the_directory_and_snapshots_with_the_daily_bars():
	ibkr = FakeIBKR()
	market = market_on(ibkr, ny(7, 8))
	assets = await market.get_assets()
	assert [(a.symbol, a.exchange, a.kind) for a in assets] == [("AAPL", "NASDAQ", "stock"), ("GONE", "NYSE", "stock"),
		("SPY", "ARCA", "etf")]                                               # ABR$D: IB cannot write it
	found, delay = await market.get_snapshots(["AAPL", "spy", "GONE"])
	assert delay == "realtime" and [d.symbol for d in found] == ["AAPL", "SPY"]   # GONE: IB does not know it
	aapl = found[0]
	assert (aapl.last, aapl.prev_close, aapl.volume, aapl.prev_volume, aapl.close) == (12.5, 11.0, 5000.0, 400.0, 11.0)
	assert aapl.close_time == ny(4, 16) and aapl.premarket_volume == 5000.0       # 8:00: today's volume is all pre-market
	ibkr.data.snapshots["AAPL"] = snap(13.0, 11.0, 6000.0)
	(again,), _ = await market.get_snapshots(["aapl"])                        # its line held: the new numbers
	assert (again.last, again.prev_volume) == (13.0, 400.0)
	assert ibkr.data.snapshot_calls == ["AAPL", "SPY", "GONE"]                # nothing opened again
	ibkr.data.snapshots["SPY"] = snap(1.0, 1.0, 1.0, delayed=True)
	assert (await market.get_snapshots(["SPY"]))[1] == "delayed"
	with pytest.raises(ValueError, match="at most 1000"):
		await market.get_snapshots([f"S{i}" for i in range(1001)])
	await market.stop()


def row(rank: int, symbol: str, sec_type: str = "STK", currency: str = "USD") -> ScanRow:
	return ScanRow(rank, Contract(con_id=rank + 1, symbol=symbol, sec_type=sec_type, currency=currency))


def test_a_scan_request_is_checked():
	assert scan_request(" top_perc_gain ", {"priceAbove": 5.0, "volumeAbove": 1e6, "priceBelow": float("nan")}, 80) == \
		("TOP_PERC_GAIN", {"priceAbove": 5, "volumeAbove": 1000000}, 50)
	assert scan_request("HOT_BY_VOLUME", {"marketCapAbove1e6": 2.5}, 0)[1:] == ({"marketCapAbove1e6": 2.5}, 1)
	with pytest.raises(ValueError, match="scan code"):
		scan_request("TOP;priceAbove=1", {}, 50)
	with pytest.raises(ValueError, match="scan filter"):
		scan_request("TOP_PERC_GAIN", {"priceAbove;x": 1.0}, 50)


async def test_a_scan_keeps_the_us_stocks_best_first():
	ibkr = FakeIBKR()
	ibkr.scans["TOP_PERC_GAIN"] = [row(0, "AAPL"), row(1, "BRK B"), row(2, "EURUSD", "CASH"), row(3, "SAP", currency="EUR"),
		row(4, "AAPL"), row(5, "WSTNU.OLD"), row(6, "MSFT")]
	market = market_on(ibkr, ny(7, 8))
	assert "scanner" in market.features
	assert await market.scan("top_perc_gain", {"priceAbove": 5.0}, 50) == ["AAPL", "BRK.B", "MSFT"]
	assert ibkr.scanned == [("TOP_PERC_GAIN", {"priceAbove": 5}, 50)]
	await market.stop()


async def test_the_gateway_answers_assets_and_snapshots_on_ib():
	ibkr = FakeIBKR()
	source = ib.IBSource(ibkr=ibkr)
	core = GatewayCore(market=market_on(ibkr, ny(7, 8)), broker=ib.IBBroker(source), port=free_port())
	core.market.ib = source
	await core.start()
	session = aiohttp.ClientSession()
	try:
		ws = await session.ws_connect(f"ws://127.0.0.1:{core.port}/")
		conn = Conn(ws)
		await conn.send(Hello(protocol=PROTOCOL_VERSION, client="test"))
		welcome = await conn.wait(lambda m: isinstance(m, Welcome))
		assert {"assets", "snapshots"} <= set(welcome.features) and "market_snapshot" not in welcome.features
		await conn.send(GetAssets(request_id=1))
		assets = await conn.wait(lambda m: isinstance(m, Assets))
		assert [a.symbol for a in assets.assets] == ["AAPL", "GONE", "SPY"] and not assets.text
		await conn.send(GetSnapshots(request_id=2, symbols=["SPY", "AAPL"]))
		snaps = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 2)
		assert [s.symbol for s in snaps.snapshots] == ["SPY", "AAPL"] and snaps.delay == "realtime"
		await conn.send(GetSnapshots(request_id=3, symbols=[]))                  # the whole market: not on IB
		snaps = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 3)
		assert snaps.snapshots == [] and "no the whole market" in snaps.text
		ibkr.scans["HOT_BY_VOLUME"] = [row(0, "SPY"), row(1, "AAPL")]
		await conn.send(GetScan(request_id=4, code="HOT_BY_VOLUME", filters={"priceAbove": 2.0}))
		scan = await conn.wait(lambda m: isinstance(m, Scan) and m.request_id == 4)
		assert scan.symbols == ["SPY", "AAPL"] and scan.code == "HOT_BY_VOLUME" and not scan.text
		await conn.send(GetScan(request_id=5, code="NO_SUCH_SCAN"))              # IB refuses it: the text says so
		scan = await conn.wait(lambda m: isinstance(m, Scan) and m.request_id == 5)
		assert scan.symbols == [] and "162" in scan.text
		await conn.send(GetScan(request_id=6, code="HOT_BY_VOLUME", filters={"bogus": 1.0}))
		scan = await conn.wait(lambda m: isinstance(m, Scan) and m.request_id == 6)
		assert scan.symbols == [] and "not a scan filter" in scan.text and len(ibkr.scanned) == 2
	finally:
		await session.close()
		await core.stop()


def test_the_day_whose_pre_market_volume_a_snapshot_carries():
	from brackfast_gateway.gateway.ib_screener import premarket_day, premarket_from_bars
	assert premarket_day(ny(7, 3, 59), ny(4, 16)) == date(2026, 12, 4)       # Monday before 4:00: Friday's
	assert premarket_day(ny(7, 4), ny(4, 16)) == date(2026, 12, 7)
	assert premarket_day(ny(7, 18), None) == date(2026, 12, 7)               # after hours: today's
	assert premarket_day(ny(6, 12), ny(4, 16)) == date(2026, 12, 4)          # Sunday: Friday's
	assert premarket_day(ny(6, 12), None) is None
	bar = lambda h, m, v: SimpleNamespace(ts=ny(7, h, m), volume=v)
	rows = [bar(3, 30, 1.0), bar(4, 0, 10.0), bar(9, 0, 20.0), bar(9, 30, 100.0), bar(16, 0, 1000.0)]
	assert premarket_from_bars(rows, date(2026, 12, 7)) == 30.0               # 4:00 - 9:30 only


async def test_after_the_open_the_pre_market_volume_comes_from_bars_once_a_day():
	ibkr = FakeIBKR()
	market = market_on(ibkr, ny(7, 11))
	bar = lambda h, m, v: SimpleNamespace(timestamp=ny(7, h, m), open=1.0, high=1.0, low=1.0, close=1.0, volume=v)
	ibkr.data.bars["SPY"] += [bar(3, 30, 1.0), bar(4, 0, 100.0), bar(8, 30, 2000.0), bar(9, 0, 30000.0), bar(9, 30, 9.0)]
	(spy,), _ = await market.get_snapshots(["SPY"])
	assert spy.premarket_volume == 32100.0 and spy.volume == 9000.0               # 4:00, 8:30, 9:00
	ibkr.data.bars["SPY"].append(bar(9, 15, 5.0))                            # not asked again the same day
	(spy,), _ = await market.get_snapshots(["SPY"])
	assert spy.premarket_volume == 32100.0
	await market.stop()
