"""A screener's data (GetAssets, GetSnapshots): Alpaca's assets and snapshots, and the gateway answering both
messages (and SearchSymbols, GetNews) over the wire, on a stub data source. Massive's tests went with Massive
(removed 2026-11-30, to come back once tested better)."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import aiohttp
import msgspec

from brackfast_gateway.alpaca import Asset, BarsPage, CalendarDay, NewsArticle, Snapshot
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.market import MarketRelay, snapshot_data
from brackfast_gateway.gateway.sim import Simulation
from brackfast_gateway.protocol import (
	PROTOCOL_VERSION, AssetData, Assets, SnapshotData, GetAssets, GetNews, GetSnapshots, Hello, News, NewsItem, SearchSymbols, Snapshots, Symbols,
	Welcome, decode_client, decode_gateway, encode,
)

from test_gateway import Conn, free_port

UTC = timezone.utc
NOW = datetime(2026, 11, 24, 18, 0, tzinfo=UTC)          # Tuesday 13:00 New York
TICKERS = [("AAA", "CS", "A Corp", "XNAS"), ("BBB", "ETF", "B Fund", "ARCX"), ("CCC.WS", "WARRANT", "C Warrants", "XNYS"),
	("DDD", "CS", "D Inc", "XNYS"), ("EEE", "ADRC", "E plc", "XNYS")]


def close(symbol: str, day: date) -> float:
	return 10.0 * (1 + "ABCDE".index(symbol[0])) + day.day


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

			async def get_news(self, symbols, limit=50, start=None, end=None):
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
	asked = []

	async def directory(get, log):
		asked.append(get)
		return {"S002": "etf", "S004": "warrant"}

	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW, directory=directory)
	assets = await relay.get_assets()
	assert len(assets) == 405 and "OTCX" not in {a.symbol for a in assets}      # tradable only, not OTC
	by = {a.symbol: a.short for a in assets}
	assert (by["S001"], by["S002"], by["S003"]) == ("easy", "hard", "no")      # shortable: easy / hard to borrow, or not
	kind = {a.symbol: a.kind for a in assets}
	assert (kind["S002"], kind["S004"], kind["S001"]) == ("etf", "warrant", "")   # the directory's; S001 "S1": not known
	await relay.get_assets()
	assert len(asked) == 1                                                       # kept with the assets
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
	four = msgspec.msgpack.encode({"msg": "assets", "request_id": 1, "assets": [["A", "A Corp", "NYSE", "easy"]]})
	assert decode_gateway(four).assets[0].kind == ""                            # before the kind: not known
	assert decode_gateway(encode(Assets(request_id=1, assets=[AssetData("SPY", "SPDR", "ARCA", "easy", "etf")]))).assets[0].kind == "etf"
	assert decode_client(encode(GetSnapshots(request_id=2))).symbols == []
	old = msgspec.msgpack.encode({"msg": "welcome", "protocol": 3, "gateway": "g", "broker": "b", "environment": "paper",
		"account": "x"})
	assert decode_gateway(old).features == []                                    # an older gateway's Welcome


class StubMarket:
	"""A data source without the network: a list of assets (TICKERS) and end-of-day snapshots, no news."""

	provider, feed, source, cache = "Stub", "", "stub", None
	connected = True
	features = ("assets", "snapshots", "market_snapshot")

	def __init__(self) -> None:
		self.symbols: set[str] = set()
		self.asked = 0

	async def check(self) -> None:
		pass

	async def start(self) -> None:
		pass

	async def stop(self) -> None:
		pass

	def add(self, symbols, quotes: bool, bars: bool) -> None:
		pass

	def remove(self, symbols, quotes: bool, bars: bool) -> None:
		pass

	async def get_assets(self) -> list[AssetData]:
		self.asked += 1
		return [AssetData(symbol=s, name=n, exchange=x) for s, kind, n, x in TICKERS if kind != "WARRANT"]

	async def get_snapshots(self, symbols: list[str]) -> tuple[list[SnapshotData], str]:
		known = {s for s, *_ in TICKERS}
		wanted = [s for s in symbols if s in known] if symbols else sorted(known)
		return [SnapshotData(symbol=s, ts=NOW, last=2.0, prev_close=1.5, open=1.0, high=3.0, low=0.5,
			volume=500.0) for s in wanted], "end_of_day"


async def test_the_gateway_answers_a_screener(tmp_path):
	market = StubMarket()
	core = GatewayCore(market=market, port=free_port(), simulation=Simulation(file=tmp_path / "sim.json"))
	await core.start()
	async with aiohttp.ClientSession() as session:
		conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
		await conn.send(Hello(protocol=PROTOCOL_VERSION, client="test"))
		welcome = await conn.wait(lambda m: isinstance(m, Welcome))
		assert set(welcome.features) == {"assets", "symbol_search", "snapshots", "market_snapshot"}
		await conn.send(GetAssets(request_id=7))
		assets = await conn.wait(lambda m: isinstance(m, Assets))
		assert assets.request_id == 7 and len(assets.assets) == 4
		# the symbol search: from the source's list, best first, the query sent back
		await conn.send(SearchSymbols(request_id=10, query="b", limit=5))
		found = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 10)
		assert found.query == "b" and [a.symbol for a in found.assets] == ["BBB"] and found.assets[0].name == "B Fund"
		await conn.send(SearchSymbols(request_id=11, query="corp"))
		found = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 11)
		assert [a.symbol for a in found.assets] == ["AAA"]                      # a word of the name
		await conn.send(GetSnapshots(request_id=8, symbols=["aaa", "bad symbol!"]))
		snaps = await conn.wait(lambda m: isinstance(m, Snapshots))
		assert snaps.request_id == 8 and [s.symbol for s in snaps.snapshots] == ["AAA"] and snaps.delay == "end_of_day"
		core.market.features = ("snapshots",)                       # a source without the whole market
		await conn.send(GetSnapshots(request_id=9))
		refused = await conn.wait(lambda m: isinstance(m, Snapshots) and m.request_id == 9)
		assert refused.snapshots == [] and "whole market" in refused.text
		await conn.send(SearchSymbols(request_id=12, query="a"))              # no list of assets: no search
		refused = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 12)
		assert refused.assets == [] and "no symbol search" in refused.text
		await conn.send(GetNews(request_id=13, symbols=["AAA"]))             # a source without news
		refused = await conn.wait(lambda m: isinstance(m, News) and m.request_id == 13)
		assert refused.items == [] and "no news" in refused.text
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
	await GatewayCore._get_news(core, GetNews(request_id=8, symbols=["AAPL"], start=NOW, end=NOW), client)
	assert "past time span" in sent[-1].text and asked[-1] == (50, NOW)        # a source without "news_range": not asked
	ranged = []

	async def get_news_range(symbols, limit, start, end=None):
		ranged.append((limit, start, end))
		return []

	both = SimpleNamespace(provider="Alpaca", features=("news", "news_range"), get_news=get_news_range)
	core2 = SimpleNamespace(market=both, log=core.log)
	await GatewayCore._get_news(core2, GetNews(request_id=9, symbols=["AAPL"], limit=100, start=NOW, end=NOW), client)
	assert ranged == [(100, NOW, NOW)] and not sent[-1].text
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


async def test_many_symbols_bars_at_once():
	from brackfast_gateway.alpaca import BarData as AlpacaBarData
	from brackfast_gateway.protocol import BARS_MANY, BarData, BarsMany, GetBarsMany
	alpaca = StubAlpaca()
	asked = []

	async def get_bars(params):
		asked.append(params)
		return {s: msgspec.convert([{"t": "2026-11-23T05:00:00Z", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 100},
			{"t": "2026-11-24T05:00:00Z", "o": 1.5, "h": 2, "l": 1, "c": 1.8, "v": 90}], list[AlpacaBarData])
			for s in params.symbols if s != "S002"} | {"S002": []}

	alpaca.data.get_bars = get_bars
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW)
	assert "bars_many" in relay.features
	found = await relay.get_bars_many(["S001", "S002"], "1D", NOW - timedelta(days=5), None)
	assert asked[-1].symbols == ["S001", "S002"] and asked[-1].timeframe == "1Day" and asked[-1].sort == "asc"
	assert list(found) == ["S001"] and [b.close for b in found["S001"]] == [1.5, 1.8]     # S002: none, left out
	# the gateway: checked, then by symbol
	sent = []
	client = SimpleNamespace(send=sent.append)
	core = SimpleNamespace(market=relay, log=SimpleNamespace(warning=lambda *a: None))
	await GatewayCore._get_bars_many(core, GetBarsMany(request_id=1, symbols=["s001", "bad symbol!"], timeframe="1D", start=NOW), client)
	assert sent[-1].request_id == 1 and list(sent[-1].bars) == ["S001"] and not sent[-1].text
	await GatewayCore._get_bars_many(core, GetBarsMany(request_id=2, symbols=["S001"] * (BARS_MANY + 1), timeframe="1D", start=NOW), client)
	assert sent[-1].bars == {} and "at once" in sent[-1].text
	await GatewayCore._get_bars_many(core, GetBarsMany(request_id=3, symbols=["S001"], timeframe="7D", start=NOW), client)
	assert "unknown timeframe" in sent[-1].text
	core.market = SimpleNamespace(provider="Stub", features=())
	await GatewayCore._get_bars_many(core, GetBarsMany(request_id=4, symbols=["S001"], timeframe="1D", start=NOW), client)
	assert "no bars of many symbols" in sent[-1].text
	# over the wire
	back = decode_gateway(encode(BarsMany(request_id=5, timeframe="1D", bars={"A": [BarData(NOW, 1, 2, 0.5, 1.5, 10)]})))
	assert back.bars["A"][0].close == 1.5 and back.text == ""
	assert decode_client(encode(GetBarsMany(request_id=6, symbols=["A"], timeframe="1D", start=NOW))).end is None
