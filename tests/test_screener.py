"""A screener's data (GetAssets, GetSnapshots): Massive on the free plan (the grouped day bars, end of day) and on a
plan with snapshots, Alpaca's snapshots, and the gateway answering both messages."""
import asyncio
from datetime import date, datetime, timedelta, timezone

import aiohttp
import msgspec
from aiohttp import web

from brackfast_gateway.alpaca import Asset, Snapshot
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.market import MarketRelay, snapshot_data
from brackfast_gateway.gateway.massive import massive_snapshot
from brackfast_gateway.gateway.sim import Simulation
from brackfast_gateway.protocol import (
	PROTOCOL_VERSION, Assets, GetAssets, GetSnapshots, Hello, Snapshots, Welcome, decode_gateway, encode,
)

from test_gateway import Conn, free_port
from test_massive import KEY, NOW, FakeMassive, relay_on

UTC = timezone.utc
# NOW: Tuesday 2026-11-24, 13:00 New York; its own grouped bars are not there yet (end of day)
TICKERS = [("AAA", "CS", "A Corp", "XNAS"), ("BBB", "ETF", "B Fund", "ARCX"), ("CCC.WS", "WARRANT", "C Warrants", "XNYS"),
	("DDD", "CS", "D Inc", "XNYS"), ("EEE", "ADRC", "E plc", "XNYS")]


def close(symbol: str, day: date) -> float:
	return 10.0 * (1 + "ABCDE".index(symbol[0])) + day.day


class ScreenerMassive(FakeMassive):
	"""The fake Massive with a screener's endpoints: the reference list (``per_page`` a page), the grouped day bars
	(weekdays before NOW's day), the full-market snapshot (``plan_snapshots``: a paid plan's, else refused)."""

	def __init__(self, plan_snapshots: bool = False, per_page: int = 2) -> None:
		super().__init__()
		self.plan_snapshots = plan_snapshots
		self.per_page = per_page
		self.today = NOW.date()                          # its grouped bars are not there yet (end of day)
		self.app.router.add_get("/v3/reference/tickers", self.tickers)
		self.app.router.add_get("/v2/aggs/grouped/locale/us/market/stocks/{day}", self.grouped)
		self.app.router.add_get("/v2/snapshot/locale/us/markets/stocks/tickers", self.market)

	async def tickers(self, request):
		self.authorized(request)
		at = int(request.query.get("cursor") or 0)
		page = TICKERS[at:at + self.per_page]
		body = {"status": "OK", "results": [{"ticker": t, "type": k, "name": n, "primary_exchange": x} for t, k, n, x in page]}
		if at + self.per_page < len(TICKERS):
			body["next_url"] = f"{self.url}/v3/reference/tickers?cursor={at + self.per_page}"
		return web.json_response(body)

	async def grouped(self, request):
		self.authorized(request)
		if self.busy:
			self.busy -= 1
			return web.json_response({"status": "ERROR", "error": "too many"}, status=429, headers={"Retry-After": "0"})
		day = date.fromisoformat(request.match_info["day"])
		if day >= self.today:
			return web.json_response({"status": "NOT_AUTHORIZED", "message": "Attempted to request today's data before end of day."},
				status=403)
		if day.weekday() >= 5 or day == date(2026, 11, 19):      # a weekend, and a made-up holiday (Thursday)
			return web.json_response({"status": "OK", "resultsCount": 0})
		t = int(datetime(day.year, day.month, day.day, 21, tzinfo=UTC).timestamp() * 1000)
		rows = [{"T": s, "o": close(s, day) - 1, "h": close(s, day) + 1, "l": close(s, day) - 2, "c": close(s, day),
			"v": 1000.0, "vw": close(s, day), "t": t} for s, kind, _n, _x in TICKERS if kind != "WARRANT"]
		return web.json_response({"status": "OK", "resultsCount": len(rows), "results": rows})

	async def market(self, request):
		self.authorized(request)
		if not self.plan_snapshots:
			return web.json_response({"status": "NOT_AUTHORIZED", "message": "You are not entitled to this data."},
				status=403)
		wanted = set((request.query.get("tickers") or "").split(",")) - {""}
		ns = int(NOW.timestamp() * 1e9)
		tickers = [{"ticker": s, "day": {"o": 1, "h": 3, "l": 0.5, "c": 2, "v": 500}, "prevDay": {"c": 1.5},
			"lastTrade": {"p": 2.25, "t": ns}, "updated": ns} for s, *_ in TICKERS if not wanted or s in wanted]
		return web.json_response({"status": "OK", "count": len(tickers), "tickers": tickers})


async def test_massive_free_plan_assets_and_end_of_day_snapshots():
	async with ScreenerMassive() as fake:
		relay, _ = relay_on(fake)
		assets = await relay.get_assets()
		assert [a.symbol for a in assets] == ["AAA", "BBB", "DDD", "EEE"]     # pages followed, the warrant left out
		assert assets[0].name == "A Corp" and assets[0].exchange == "XNAS"
		pages = fake.requests.count("/v3/reference/tickers")
		assert pages == 3 and await relay.get_assets() == assets and fake.requests.count("/v3/reference/tickers") == 3
		fake.busy = 1                                    # the plan's limit once: waited for, tried again
		snaps, delay = await relay.get_snapshots([])
		assert delay == "end_of_day" and relay.has_snapshots is False
		# today (Tuesday) not there yet, Monday the newest day, the Friday before its previous one
		monday, friday = date(2026, 11, 23), date(2026, 11, 20)
		assert [s.symbol for s in snaps] == ["AAA", "BBB", "DDD", "EEE"]
		aaa = snaps[0]
		assert (aaa.last, aaa.prev_close, aaa.open, aaa.volume) == (close("AAA", monday), close("AAA", friday),
			close("AAA", monday) - 1, 1000.0)
		assert aaa.ts.date() == monday
		before = len(fake.requests)
		snaps, _ = await relay.get_snapshots(["DDD", "zzz"])
		assert [s.symbol for s in snaps] == ["DDD"]
		# the past days kept: only today asked again (no snapshot asked again: the plan has none)
		assert fake.requests[before:] == ["/v2/aggs/grouped/locale/us/market/stocks/2026-11-24"]
		await relay.stop()


async def test_massive_holiday_and_weekend_are_skipped():
	async with ScreenerMassive() as fake:
		relay, _ = relay_on(fake)
		relay.clock = lambda: datetime(2026, 11, 23, 18, tzinfo=UTC)     # Monday: Friday, then (Thursday a holiday) Wednesday
		fake.today = date(2026, 11, 23)
		snaps, _ = await relay.get_snapshots(["AAA"])
		assert snaps[0].last == close("AAA", date(2026, 11, 20)) and snaps[0].prev_close == close("AAA", date(2026, 11, 18))
		assert not any(p.endswith(("2026-11-21", "2026-11-22")) for p in fake.requests)      # weekends not asked
		await relay.stop()


async def test_massive_plan_with_snapshots():
	async with ScreenerMassive(plan_snapshots=True) as fake:
		relay, _ = relay_on(fake)
		snaps, delay = await relay.get_snapshots(["BBB", "AAA"])
		assert delay == "delayed" and relay.has_snapshots is True
		assert [(s.symbol, s.last, s.prev_close, s.high) for s in snaps] == [("AAA", 2.25, 1.5, 3.0), ("BBB", 2.25, 1.5, 3.0)]
		assert not any("grouped" in p for p in fake.requests)
		await relay.stop()
	assert massive_snapshot({"ticker": "X", "day": {"c": 0}}) is None             # no price at all
	assert massive_snapshot({"ticker": "X", "min": {"c": 4.0}, "day": {"c": 3.9}}).last == 4.0


class StubStocks:
	is_ready = True

	def on(self, *a):
		pass

	def on_ready(self, *a):
		pass

	def on_disconnected(self, *a):
		pass


class StubAlpaca:
	"""What MarketRelay asks Alpaca for a screener: the assets and the snapshots (by chunks)."""

	def __init__(self) -> None:
		self.stocks = StubStocks()
		self.chunks: list[list[str]] = []
		outer = self

		class Trading:
			async def get_assets(self, params):
				rows = [{"id": str(k), "symbol": f"S{k:03d}", "class": "us_equity", "exchange": "NASDAQ", "name": f"S{k}",
					"tradable": k % 10 != 0} for k in range(450)] + [{"id": "otc", "symbol": "OTCX", "class": "us_equity",
					"exchange": "OTC", "tradable": True}]
				return msgspec.convert(rows, list[Asset])

		class Data:
			async def get_snapshots(self, symbols):
				outer.chunks.append(list(symbols))
				body = {s: {"latestTrade": {"t": "2026-11-24T18:00:00Z", "p": 5.0, "s": 100},
					"dailyBar": {"t": "2026-11-24T05:00:00Z", "o": 4, "h": 6, "l": 3, "c": 5.0, "v": 9000},
					"prevDailyBar": {"t": "2026-11-23T05:00:00Z", "o": 4, "h": 5, "l": 3, "c": 4.5, "v": 8000}}
					for s in symbols if s != "S001"}
				return msgspec.convert(body, dict[str, Snapshot])

		self.trading, self.data = Trading(), Data()


async def test_alpaca_assets_and_snapshots_in_chunks():
	alpaca = StubAlpaca()
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW)
	assets = await relay.get_assets()
	assert len(assets) == 405 and "OTCX" not in {a.symbol for a in assets}      # tradable only, not OTC
	snaps, delay = await relay.get_snapshots([])
	assert delay == "realtime" and [len(c) for c in alpaca.chunks] == [200, 200, 5]
	assert len(snaps) == 404                                                     # S001 has no snapshot
	s = snaps[0]
	assert (s.symbol, s.last, s.prev_close, s.open, s.volume) == ("S002", 5.0, 4.5, 4.0, 9000.0)
	assert snapshot_data("X", msgspec.convert({}, Snapshot)) is None


def test_messages_round_trip():
	from brackfast_gateway.protocol import AssetData, SnapshotData, decode_client
	snaps = Snapshots(request_id=3, snapshots=[SnapshotData(symbol="A", ts=NOW, last=1, prev_close=0.5, open=1, high=2,
		low=0.5, volume=10)], delay="end_of_day")
	assert decode_gateway(encode(snaps)) == snaps
	assert decode_gateway(encode(Assets(request_id=1, assets=[AssetData(symbol="A", name="A Corp")]))).assets[0].name == "A Corp"
	assert decode_client(encode(GetSnapshots(request_id=2))).symbols == []
	old = msgspec.msgpack.encode({"msg": "welcome", "protocol": 3, "gateway": "g", "broker": "b", "environment": "paper",
		"account": "x"})
	assert decode_gateway(old).features == []                                    # an older gateway's Welcome


async def test_the_gateway_answers_a_screener(tmp_path):
	async with ScreenerMassive() as fake:
		relay, _ = relay_on(fake)
		relay._stream = asyncio.get_running_loop().create_future()
		core = GatewayCore(market=relay, port=free_port(), simulation=Simulation(file=tmp_path / "sim.json"))
		await core.start()
		async with aiohttp.ClientSession() as session:
			conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
			await conn.send(Hello(protocol=PROTOCOL_VERSION, client="test"))
			welcome = await conn.wait(lambda m: isinstance(m, Welcome))
			assert set(welcome.features) == {"assets", "snapshots", "market_snapshot"}
			await conn.send(GetAssets(request_id=7))
			assets = await conn.wait(lambda m: isinstance(m, Assets))
			assert assets.request_id == 7 and len(assets.assets) == 4
			await conn.send(GetSnapshots(request_id=8, symbols=["aaa", "bad symbol!"]))
			snaps = await conn.wait(lambda m: isinstance(m, Snapshots))
			assert snaps.request_id == 8 and [s.symbol for s in snaps.snapshots] == ["AAA"] and snaps.delay == "end_of_day"
			core.market.features = ("snapshots",)                       # a source without the whole market (Yahoo)
			await conn.send(GetSnapshots(request_id=9))
			refused = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 9)
			assert refused.snapshots == [] and "whole market" in refused.text
		relay._stream = None
		await core.stop()
