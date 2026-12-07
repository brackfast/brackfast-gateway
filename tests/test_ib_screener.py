"""A screener's data on IB (ib_screener.py, IBMarket's assets and snapshots; 2026-12-07): the daily bars' numbers, the
snapshot pump (lines at a time, small requests first, kept numbers for the whole market, IB's 101), and the gateway
answering GetAssets / GetSnapshots over its websocket with a fake IB behind it. No IB Gateway."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import aiohttp
import pytest

from brackfast_gateway.gateway import ib
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.ib_screener import DayNumbers, SnapshotPump, day_numbers, part_of_day
from brackfast_gateway.ibkrio.errors import IBKRError
from brackfast_gateway.ibkrio.models.market import BarData as IBBarData, Snapshot, TradeData
from brackfast_gateway.protocol import (
	Assets, BarData, GetAssets, GetSnapshots, Hello, PROTOCOL_VERSION, Snapshots, Welcome,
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


async def test_the_pump_holds_lines_fetches_once_and_serves_small_requests_first():
	order, running, most = [], [0], [0]
	release = asyncio.Event()

	async def fetch(symbol):
		order.append(symbol)
		running[0] += 1
		most[0] = max(most[0], running[0])
		await release.wait()
		running[0] -= 1
		return None if symbol == "NONE" else symbol.lower()

	pump = SnapshotPump(fetch, at_once=2, rate=1000.0)
	market = asyncio.ensure_future(pump.get([f"M{i}" for i in range(6)], big=True))
	await asyncio.sleep(0.01)
	small = asyncio.ensure_future(pump.get(["W1", "M5", "NONE", "W1"]))     # M5 queued by the big one: moved up
	await asyncio.sleep(0.01)
	release.set()
	assert await small == {"W1": "w1", "M5": "m5"}                            # NONE: IB does not know it
	found = await market
	assert sorted(found) == [f"M{i}" for i in range(6)]
	# (the order lines were opened in: pacing may let the next one start before the one taken just before it)
	assert order[:4] == ["M0", "M1", "W1", "M5"] and "NONE" in order[4:6]
	assert len(order) == len(set(order)) == 8 and most[0] == 2
	# a big request again within MARKET_KEEP: the kept numbers, nothing asked; a small one asks again
	assert len(await pump.get([f"M{i}" for i in range(6)], big=True)) == 6 and len(order) == 8
	await pump.get(["M0"])
	assert order[-1] == "M0" and len(order) == 9
	await pump.stop()


async def test_the_pump_waits_when_no_line_is_free_and_reports_errors(monkeypatch):
	from brackfast_gateway.gateway import ib_screener
	monkeypatch.setattr(ib_screener, "LINES_FULL_WAIT", 0.01)
	tries = []

	async def fetch(symbol):
		tries.append(symbol)
		if symbol == "FULL" and tries.count("FULL") < 3:
			raise IBKRError(101, "Max number of tickers has been reached")
		if symbol == "BAD":
			raise ConnectionError("not connected to the gateway")
		return symbol

	pump = SnapshotPump(fetch, rate=1000.0)
	assert await pump.get(["FULL"]) == {"FULL": "FULL"} and tries.count("FULL") == 3
	assert await pump.get(["BAD"], big=True) == {} and isinstance(pump.error, ConnectionError)
	await pump.get(["BAD"], big=True)
	assert tries.count("BAD") == 2                                            # a failed one is not kept
	await pump.stop()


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
	found, delay = await market.get_snapshots([])                             # the whole market
	assert delay == "realtime" and [d.symbol for d in found] == ["AAPL", "SPY"]   # GONE: IB does not know it
	aapl = found[0]
	assert (aapl.last, aapl.prev_close, aapl.volume, aapl.prev_volume, aapl.close) == (12.5, 11.0, 5000.0, 400.0, 11.0)
	assert aapl.close_time == ny(4, 16) and aapl.premarket_volume == 0.0
	asked = list(ibkr.data.snapshot_calls)
	(again,), _ = await market.get_snapshots(["aapl"])                        # a watchlist: asked again, bars kept
	assert again.prev_volume == 400.0 and ibkr.data.snapshot_calls == [*asked, "AAPL"]
	ibkr.data.snapshots["SPY"] = snap(1.0, 1.0, 1.0, delayed=True)
	assert (await market.get_snapshots(["SPY"]))[1] == "delayed"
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
		assert {"assets", "snapshots", "market_snapshot"} <= set(welcome.features)
		await conn.send(GetAssets(request_id=1))
		assets = await conn.wait(lambda m: isinstance(m, Assets))
		assert [a.symbol for a in assets.assets] == ["AAPL", "GONE", "SPY"] and not assets.text
		await conn.send(GetSnapshots(request_id=2, symbols=[]))
		snaps = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 2)
		assert [s.symbol for s in snaps.snapshots] == ["AAPL", "SPY"] and snaps.delay == "realtime"
	finally:
		await session.close()
		await core.stop()
