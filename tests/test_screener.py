"""A screener's data (GetAssets, GetSnapshots): Massive on the free plan (the grouped day bars, end of day) and on a
plan with snapshots, Alpaca's snapshots, and the gateway answering both messages."""
import asyncio
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import aiohttp
import msgspec
from aiohttp import web

from brackfast_gateway.alpaca import Asset, BarsPage, CalendarDay, NewsArticle, Snapshot
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.market import MarketRelay, snapshot_data
from brackfast_gateway.gateway.massive import massive_snapshot
from brackfast_gateway.gateway.sim import Simulation
from brackfast_gateway.protocol import (
	PROTOCOL_VERSION, Assets, GetAssets, GetNews, GetSnapshots, Hello, News, NewsItem, SearchSymbols, Snapshots, Symbols,
	Welcome, decode_client, decode_gateway, encode,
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
		self.app.router.add_get("/v3/snapshot", self.unified)

	async def unified(self, request):
		"""The unified snapshot's session: today's close 2.0, the previous one 1.5 (a paid plan)."""
		self.authorized(request)
		wanted = (request.query.get("ticker.any_of") or "").split(",")
		return web.json_response({"status": "OK", "results": [{"ticker": s, "session": {"close": 2.0, "previous_close": 1.5,
			"change_percent": 33.3}} for s in wanted if s]})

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
		tickers = [{"ticker": s, "day": {"o": 1, "h": 3, "l": 0.5, "c": 2, "v": 500}, "prevDay": {"c": 1.5, "v": 700},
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
		assert aaa.ts.date() == monday and aaa.prev_volume == 1000.0     # Friday's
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
		assert snaps[0].prev_volume == 700.0
		assert not any("grouped" in p for p in fake.requests)
		await relay.stop()
	assert massive_snapshot({"ticker": "X", "day": {"c": 0}}) is None             # no price at all


async def test_massive_regular_close_outside_the_session():
	async with ScreenerMassive(plan_snapshots=True) as fake:
		relay, _ = relay_on(fake)
		snaps, _ = await relay.get_snapshots(["AAA"])
		assert snaps[0].close == 0.0 and "/v3/snapshot" not in fake.requests       # 13:00 New York: in the session
		relay.clock = lambda: datetime(2026, 11, 24, 22, tzinfo=UTC)                 # 17:00: after hours, today's close
		snaps, _ = await relay.get_snapshots(["AAA"])
		assert snaps[0].close == 2.0
		relay.clock = lambda: datetime(2026, 11, 24, 13, tzinfo=UTC)                 # 08:00: pre-market, the one before
		snaps, _ = await relay.get_snapshots(["AAA"])
		assert snaps[0].close == 1.5
		snaps, _ = await relay.get_snapshots([])                                     # the whole market: none (250 a request)
		assert all(s.close == 0.0 for s in snaps)
		await relay.stop()
	async with ScreenerMassive() as fake:                                            # the free plan: end of day, none
		relay, _ = relay_on(fake)
		relay.clock = lambda: datetime(2026, 11, 24, 22, tzinfo=UTC)
		snaps, _ = await relay.get_snapshots(["AAA"])
		assert snaps[0].close == 0.0 and "/v3/snapshot" not in fake.requests
		await relay.stop()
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
			async def get_calendar(self, start, end):
				# Monday 23rd a whole day, Wednesday 25th a half day (13:00)
				return [msgspec.convert({"date": d, "open": "09:30", "close": c}, CalendarDay)
					for d, c in (("2026-11-23", "16:00"), ("2026-11-24", "16:00"), ("2026-11-25", "13:00"))]

			async def get_assets(self, params):
				rows = [{"id": str(k), "symbol": f"S{k:03d}", "class": "us_equity", "exchange": "NASDAQ", "name": f"S{k}",
					"tradable": k % 10 != 0, "shortable": k % 3 != 0, "easy_to_borrow": k % 3 == 1} for k in range(450)] + [{"id": "otc", "symbol": "OTCX", "class": "us_equity",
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

			async def get_news(self, symbols, limit=50, start=None):
				outer.news.append((list(symbols), limit, start))
				return msgspec.convert([{"id": 7, "headline": "S002 rises", "created_at": "2026-11-24T18:00:00Z",
					"symbols": ["S002"], "source": "benzinga", "url": "https://x/7"}], list[NewsArticle])

			def iter_bars(self, params):
				outer.bar_requests.append(params)

				async def pages():
					end = params.end + timedelta(seconds=1)
					bars = {s: [{"t": (end - timedelta(minutes=m)).isoformat(), "o": 1, "h": 1, "l": 1, "c": 10.0 - m,
						"v": 1} for m in (3, 2, 1)] for s in params.symbols if s != "S002"}       # S002: no trades then
					yield msgspec.convert({"bars": bars}, BarsPage)
				return pages()

		self.bar_requests: list = []
		self.news: list = []
		self.trading, self.data = Trading(), Data()


async def test_alpaca_assets_and_snapshots_in_chunks():
	alpaca = StubAlpaca()
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW)
	assets = await relay.get_assets()
	assert len(assets) == 405 and "OTCX" not in {a.symbol for a in assets}      # tradable only, not OTC
	by = {a.symbol: a.short for a in assets}
	assert (by["S001"], by["S002"], by["S003"]) == ("easy", "hard", "no")      # shortable: easy / hard to borrow, or not
	snaps, delay = await relay.get_snapshots([])
	assert delay == "realtime" and [len(c) for c in alpaca.chunks] == [200, 200, 5]
	assert len(snaps) == 404                                                     # S001 has no snapshot
	s = snaps[0]
	assert (s.symbol, s.last, s.prev_close, s.open, s.volume) == ("S002", 5.0, 4.5, 4.0, 9000.0)
	assert s.prev_volume == 8000.0
	assert snapshot_data("X", msgspec.convert({}, Snapshot)) is None
	assert all(s.close == 0.0 and s.close_time is None for s in snaps)    # NOW: Tuesday 13:00 New York, in the session


async def test_alpaca_regular_close_from_the_calendar():
	alpaca = StubAlpaca()
	now = [datetime(2026, 11, 25, 20, tzinfo=UTC)]               # Wednesday 15:00 New York: after the half day's 13:00
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: now[0])
	assert await relay.last_session_end() == datetime(2026, 11, 25, 18, tzinfo=UTC)
	snaps, _ = await relay.get_snapshots(["S003", "S002"])
	by = {s.symbol: s for s in snaps}
	assert by["S003"].close == 9.0 and by["S002"].close == 0.0   # the last minute bar's close; no trades: not known
	closes = [p for p in alpaca.bar_requests if p.timeframe == "1Min"]
	assert closes[-1].end == datetime(2026, 11, 25, 17, 59, 59, tzinfo=UTC)
	asked = len(alpaca.bar_requests)
	await relay.get_snapshots(["S003"])
	assert len(alpaca.bar_requests) == asked                     # kept for the session
	now[0] = datetime(2026, 11, 24, 15, tzinfo=UTC)              # Tuesday 10:00: in the session, none
	assert await relay.last_session_end() is None
	now[0] = datetime(2026, 11, 24, 13, tzinfo=UTC)              # Tuesday 08:00: Monday's 16:00
	assert await relay.last_session_end() == datetime(2026, 11, 23, 21, tzinfo=UTC)


async def test_alpaca_regular_close_is_the_daily_bars_when_it_is_that_sessions():
	"""The official close (with the closing auction): the snapshot's daily bar's close when it is the last
	session's day; no minute bars asked for those."""
	alpaca = StubAlpaca()
	now = [datetime(2026, 11, 24, 23, tzinfo=UTC)]               # Tuesday 18:00 New York: after Tuesday's 16:00
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: now[0])
	snaps, _ = await relay.get_snapshots(["S003", "S002"])
	assert [s.close for s in snaps] == [5.0, 5.0]                # the daily bar of the 24th (not the minute bars' 9.0)
	assert snaps[0].close_time == datetime(2026, 11, 24, 21, tzinfo=UTC)    # made at the session's end, 16:00
	assert not [p for p in alpaca.bar_requests if p.timeframe == "1Min"]
	now[0] = datetime(2026, 11, 25, 12, tzinfo=UTC)              # Wednesday 07:00: still Tuesday's session, kept
	snaps, _ = await relay.get_snapshots(["S003"])
	assert snaps[0].close == 5.0


def test_messages_round_trip():
	from brackfast_gateway.protocol import AssetData, SnapshotData, decode_client
	snaps = Snapshots(request_id=3, snapshots=[SnapshotData(symbol="A", ts=NOW, last=1, prev_close=0.5, open=1, high=2,
		low=0.5, volume=10)], delay="end_of_day")
	assert decode_gateway(encode(snaps)) == snaps
	nine = msgspec.msgpack.encode({"msg": "snapshots", "request_id": 3, "snapshots": [["A", NOW.isoformat(), 1, 0.5, 1, 2,
		0.5, 10, 0.75]]})
	old = decode_gateway(nine).snapshots[0]
	assert (old.close, old.prev_volume) == (0.75, 0.0)                         # an older gateway's: not known
	assert decode_gateway(encode(Assets(request_id=1, assets=[AssetData(symbol="A", name="A Corp")]))).assets[0].name == "A Corp"
	assert decode_gateway(encode(Assets(request_id=1, assets=[AssetData("A", "A Corp", "NYSE", "easy")]))).assets[0].short == "easy"
	three = msgspec.msgpack.encode({"msg": "assets", "request_id": 1, "assets": [["A", "A Corp", "NYSE"]]})
	assert decode_gateway(three).assets[0].short == ""                          # an older gateway's asset: not known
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
			assert set(welcome.features) == {"assets", "symbol_search", "snapshots", "market_snapshot"}
			await conn.send(GetAssets(request_id=7))
			assets = await conn.wait(lambda m: isinstance(m, Assets))
			assert assets.request_id == 7 and len(assets.assets) == 4
			# the symbol search: from the source's list (kept: not asked again), best first, the query sent back
			asked = fake.requests.count("/v3/reference/tickers")
			await conn.send(SearchSymbols(request_id=10, query="b", limit=5))
			found = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 10)
			assert found.query == "b" and [a.symbol for a in found.assets] == ["BBB"] and found.assets[0].name == "B Fund"
			await conn.send(SearchSymbols(request_id=11, query="corp"))
			found = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 11)
			assert [a.symbol for a in found.assets] == ["AAA"]                      # a word of the name
			assert fake.requests.count("/v3/reference/tickers") == asked
			await conn.send(GetSnapshots(request_id=8, symbols=["aaa", "bad symbol!"]))
			snaps = await conn.wait(lambda m: isinstance(m, Snapshots))
			assert snaps.request_id == 8 and [s.symbol for s in snaps.snapshots] == ["AAA"] and snaps.delay == "end_of_day"
			core.market.features = ("snapshots",)                       # a source without the whole market (Yahoo)
			await conn.send(GetSnapshots(request_id=9))
			refused = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 9)
			assert refused.snapshots == [] and "whole market" in refused.text
			await conn.send(SearchSymbols(request_id=12, query="a"))              # no list of assets: no search
			refused = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 12)
			assert refused.assets == [] and "no symbol search" in refused.text
			await conn.send(GetNews(request_id=13, symbols=["AAA"]))             # Massive: no news
			refused = await conn.wait(lambda m: isinstance(m, News) and m.request_id == 13)
			assert refused.items == [] and "no news" in refused.text
		relay._stream = None
		await core.stop()


async def test_alpaca_premarket_volume_for_given_symbols():
	alpaca = StubAlpaca()
	now = [datetime(2026, 11, 24, 13, tzinfo=UTC)]               # Tuesday 08:00 New York: in the pre-market
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: now[0])
	snaps, _ = await relay.get_snapshots(["S003"])
	assert snaps[0].premarket_volume == 3.0                     # the stub's three bars, one share each
	pm = [p for p in alpaca.bar_requests if p.timeframe == "30Min"][-1]
	assert pm.start == datetime(2026, 11, 24, 9, tzinfo=UTC) and pm.end == now[0] - timedelta(seconds=1)   # 4:00 - now
	asked = len(alpaca.bar_requests)
	await relay.get_snapshots(["S003"])
	assert len([p for p in alpaca.bar_requests[asked:] if p.timeframe == "30Min"]) == 0   # asked moments ago: kept
	now[0] = datetime(2026, 11, 24, 16, tzinfo=UTC)              # 11:00: after the open, the whole pre-market
	await relay.get_snapshots(["S003"])
	pm = [p for p in alpaca.bar_requests if p.timeframe == "30Min"][-1]
	assert pm.end == datetime(2026, 11, 24, 14, 29, 59, tzinfo=UTC)
	asked = len(alpaca.bar_requests)
	now[0] += timedelta(minutes=5)
	await relay.get_snapshots(["S003"])
	assert len([p for p in alpaca.bar_requests[asked:] if p.timeframe == "30Min"]) == 0   # final: kept for the day
	asked = len(alpaca.bar_requests)
	await relay.get_snapshots([])
	assert len([p for p in alpaca.bar_requests[asked:] if p.timeframe == "30Min"]) == 0   # the whole market: not asked


async def test_alpaca_news():
	alpaca = StubAlpaca()
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW)
	assert "news" in relay.features
	items = await relay.get_news(["S002"], 20, NOW)
	assert alpaca.news == [(["S002"], 20, NOW)]
	n = items[0]
	assert (n.id, n.headline, n.source, n.symbols, n.url) == ("7", "S002 rises", "benzinga", ["S002"], "https://x/7")
	assert n.time == datetime(2026, 11, 24, 18, tzinfo=UTC)


async def test_the_gateway_answers_news():
	sent, asked = [], []
	client = SimpleNamespace(send=sent.append)

	async def get_news(symbols, limit, start):
		asked.append((limit, start))
		if symbols == ["BAD"]:
			raise RuntimeError("HTTP 500")
		return [NewsItem(id="1", time=NOW, headline=f"{symbols[0] if symbols else 'Market'} up", symbols=symbols)]

	market = SimpleNamespace(provider="Alpaca", features=("news",), get_news=get_news)
	core = SimpleNamespace(market=market, log=SimpleNamespace(warning=lambda *a: None))
	await GatewayCore._get_news(core, GetNews(request_id=1, symbols=["aapl", "not a symbol!"], limit=999), client)
	assert sent[-1].request_id == 1 and sent[-1].items[0].headline == "AAPL up" and not sent[-1].text
	assert asked[-1] == (500, None)                                             # NEWS_MAX at most
	await GatewayCore._get_news(core, GetNews(request_id=6, symbols=["AAPL"], start=NOW), client)
	assert asked[-1] == (50, NOW)
	await GatewayCore._get_news(core, GetNews(request_id=7, symbols=[]), client)    # no symbols: the whole market's
	assert sent[-1].items[0].headline == "Market up" and not sent[-1].text
	await GatewayCore._get_news(core, GetNews(request_id=2, symbols=["BAD"]), client)
	assert sent[-1].items == [] and sent[-1].text == "HTTP 500"
	await GatewayCore._get_news(core, GetNews(request_id=3, symbols=["not a symbol!"]), client)
	assert sent[-1].text == "no symbols"
	market.features = ()
	await GatewayCore._get_news(core, GetNews(request_id=4, symbols=["AAPL"]), client)
	assert sent[-1].text == "Alpaca: no news"
	# over the wire: both messages, the item's defaults left out
	assert decode_client(encode(GetNews(request_id=5, symbols=["A"]))).limit == 50
	assert b"symbols" in encode(GetNews(request_id=5, symbols=[]))                # sent also when empty
	back = decode_gateway(encode(News(request_id=5, items=[NewsItem(id="1", time=NOW, headline="h")])))
	assert back.items[0].headline == "h" and back.items[0].symbols == [] and back.items[0].time == NOW
