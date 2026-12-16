"""ibkrio itself (moved with it from Brackfast Orders on 2026-12-07): IB news (providers, historical news paged
backwards, repeats left out, the broad tape for the whole market) and history requests (none before 1980, daily
pages going on from the oldest bar that came). No IB Gateway."""
import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from brackfast_gateway.ibkrio.decoder import Decoder
from brackfast_gateway.ibkrio.market_data import MarketDataClient, headline_of, news_text, news_time
from brackfast_gateway.ibkrio.models import NewsArticle
from brackfast_gateway.ibkrio.models.ib import (
	Contract, ContractDetails, HistoricalNews, HistoricalNewsEnd, NewsProvider, NewsProviders,
)
from brackfast_gateway.ibkrio.protocol import In, Out

UTC = timezone.utc


def test_decoding_the_news_messages():
	d = Decoder(178)
	assert d.decode([str(In.NEWS_PROVIDERS), "2", "BRFG", "Briefing.com General Market Columns", "DJ-N", "Dow Jones"]) == \
		NewsProviders([NewsProvider("BRFG", "Briefing.com General Market Columns"), NewsProvider("DJ-N", "Dow Jones")])
	news = d.decode([str(In.HISTORICAL_NEWS), "7", "2026-11-27 18:09:00.0", "DJ-N", "DJ-N$1fe8e136", "{A:800015:L:en}Apple up"])
	assert news == HistoricalNews(7, "2026-11-27 18:09:00.0", "DJ-N", "DJ-N$1fe8e136", "{A:800015:L:en}Apple up")
	assert d.decode([str(In.HISTORICAL_NEWS_END), "7", "1"]) == HistoricalNewsEnd(7, True)
	assert headline_of(news.headline) == "Apple up" and headline_of("No metadata {x}") == "No metadata {x}"
	assert news_time(news.time) == datetime(2026, 11, 27, 18, 9, tzinfo=UTC)
	assert news_text(datetime(2026, 11, 27, 13, 9, tzinfo=timezone.utc)) == "2026-11-27 13:09:00.0"


class FakeClient:
	"""Answers reqHistoricalNews from ``pages`` (one list of (time, id, headline) per request; ("more", list): IB
	says it has more) and reqNewsProviders with ``providers``."""

	def __init__(self, pages, providers=("BRFG", "DJ-N")):
		self.pages = list(pages)
		self.providers = providers
		self.sent: list[tuple] = []

	def send(self, *fields):
		self.sent.append(fields)

	async def collect(self, send, item=(), end=(), **kw):
		send(1)
		page = self.pages.pop(0) if self.pages else []
		more = isinstance(page, tuple)
		page = page[1] if more else page
		return [HistoricalNews(1, t, "DJ-N", i, h) for t, i, h in page] + [HistoricalNewsEnd(1, more)]

	async def collect_global(self, fields, item=(), end=(), **kw):
		self.sent.append(fields)
		return [NewsProviders([NewsProvider(c, c) for c in self.providers])]


def market(client, contracts=None) -> MarketDataClient:
	return MarketDataClient(client, contracts or SimpleNamespace())


async def test_history_paged_backwards_without_repeats():
	client = FakeClient([
		("more", [("2026-11-27 18:00:00.0", "a", "{A:1}Third"), ("2026-11-27 17:00:00.0", "b", "Second"),
			("2026-11-27 17:00:00.0", "b2", "{A:2}Second")]),                      # the same story under another id
		("more", [("2026-11-27 17:00:00.0", "b", "Second"), ("2026-11-26 12:00:00.0", "c", "First")]),
		("more", [("2026-11-20 12:00:00.0", "d", "Too old")]),
		[("2026-11-19 12:00:00.0", "e", "Never asked")],
	])
	start = datetime(2026, 11, 26, 5, tzinfo=UTC)
	found = await market(client).historical_news(42, ["BRFG", "DJ-N"], start=start, limit=50)
	assert [m.article_id for m in found] == ["a", "b", "c"]                       # newest first, b2 and d left out
	first, second = client.sent[0], client.sent[1]
	assert first[:3] == (Out.REQ_HISTORICAL_NEWS, 1, 42) and first[3] == "BRFG+DJ-N"
	assert first[4] == "" and first[5] == ""                                      # no start: IB answers newest first
	assert second[5] == "2026-11-27 17:00:00.0"                                   # the next page ends at the oldest
	assert len(client.sent) == 3                                                  # past the start: no fourth request
	limited = await market(FakeClient([("more", [("2026-11-27 18:00:00.0", "a", "A"), ("2026-11-27 17:00:00.0", "b", "B")])])
		).historical_news(42, ["BRFG"], limit=1)
	assert [m.article_id for m in limited] == ["a"]


async def test_news_per_symbol_and_from_the_broad_tape():
	def details(con_id, symbol, sec_type="STK"):
		return ContractDetails(contract=Contract(con_id=con_id, symbol=symbol, sec_type=sec_type))

	async def resolve_many(symbols):
		return {s: details(100 + k, s) for k, s in enumerate(symbols)}

	asked_tapes = []

	async def contract_details(contract):
		asked_tapes.append(contract.symbol)
		return [details(900, contract.symbol, "NEWS")] if contract.symbol == "BRFG:BRFG_ALL" else []

	contracts = SimpleNamespace(resolve_many=resolve_many, details=contract_details)
	client = FakeClient([[("2026-11-27 18:00:00.0", "x", "{A:1}Both"), ("2026-11-27 16:00:00.0", "y", "Apple only")],
		[("2026-11-27 18:00:00.0", "x", "Both")]])
	data = market(client, contracts)
	found = await data.get_news(["AAPL", "NVDA"], limit=10)
	assert [(n.id, n.headline, n.symbols) for n in found] == [("x", "Both", ["AAPL", "NVDA"]), ("y", "Apple only", ["AAPL"])]
	assert isinstance(found[0], NewsArticle) and found[0].source == "DJ-N"
	assert found[0].created_at == datetime(2026, 11, 27, 18, tzinfo=UTC)
	client.pages = [[("2026-11-27 19:00:00.0", "t", "Market wrap")]]
	tape = await data.get_news([], limit=10)                                      # none: the providers' broad tapes
	assert [(n.id, n.symbols) for n in tape] == [("t", [])]
	assert asked_tapes == ["BRFG:BRFG_ALL", "DJ-N:DJ-N_ALL"]                      # DJ-N has none: left out
	assert client.sent[-1][2] == 900 and client.sent[-1][3] == "BRFG"
	await data.get_news([], limit=10)
	assert len(asked_tapes) == 2                                                   # the tapes' conIds kept
	try:
		await market(FakeClient([], providers=())).get_news(["AAPL"])
		raise AssertionError("no providers: an error")
	except Exception as exc:
		assert "no news providers" in str(exc)


async def test_no_history_request_before_1980():
	"""IB answers a request ending before 1980 with an error ("Invalid end time"): none is sent, there are no bars."""
	from brackfast_gateway.ibkrio.market_data import MarketDataClient
	from brackfast_gateway.ibkrio.models import BarsParams

	class Contracts:
		async def contract(self, symbol):
			return SimpleNamespace(sec_type="STK")
	data = MarketDataClient(None, Contracts())
	asked = []

	async def history(contract, end, span, size, what, rth):
		asked.append((end, span))
		return SimpleNamespace(bars=[])
	data._history = history
	early = BarsParams(symbols=["MMM"], timeframe="1Day", start=datetime(1973, 1, 1, tzinfo=timezone.utc),
		end=datetime(1979, 6, 1, tzinfo=timezone.utc), limit=1500, feed=None)
	assert await data.get_stock_bars(early) == {"MMM": []} and asked == []
	across = BarsParams(symbols=["MMM"], timeframe="1Day", start=datetime(1973, 1, 1, tzinfo=timezone.utc),
		end=datetime(1983, 6, 1, tzinfo=timezone.utc), limit=1500, feed=None)
	await data.get_stock_bars(across)
	assert asked and all(end - span >= datetime(1980, 1, 1, tzinfo=timezone.utc) for end, span in asked)


async def test_daily_pages_go_on_from_the_oldest_bar_that_came():
	"""IB gives no daily bars across 1996-12-10 in one request: the bars before it are asked from there, no hole."""
	from datetime import timedelta
	from brackfast_gateway.ibkrio.market_data import MarketDataClient
	from brackfast_gateway.ibkrio.models import BarsParams

	class Contracts:
		async def contract(self, symbol):
			return SimpleNamespace(sec_type="STK")
	wall = datetime(1996, 12, 10, 5, tzinfo=timezone.utc)      # (the day's bar: New York's midnight)
	days = [datetime(1990, 1, 1, 5, tzinfo=timezone.utc) + timedelta(days=i) for i in range(4000)]
	data = MarketDataClient(None, Contracts())
	asked = []

	async def history(contract, end, span, size, what, rth):
		asked.append(end)
		lo = max(end - span, wall) if end > wall else end - span      # nothing across the wall
		return SimpleNamespace(bars=[SimpleNamespace(date=d.strftime("%Y%m%d"), open=1.0, high=2.0, low=0.5, close=1.5,
			volume=10, count=1, wap=1.2) for d in days if lo <= d <= end])
	data._history = history
	start, end = datetime(1994, 6, 1, tzinfo=timezone.utc), datetime(2000, 6, 1, tzinfo=timezone.utc)
	out = (await data.get_stock_bars(BarsParams(symbols=["MMM"], timeframe="1Day", start=start, end=end, feed=None)))["MMM"]
	got = [b.timestamp.date() for b in out]
	assert len(asked) >= 2 and len(got) == len(set(got))
	assert got == [d.date() for d in days if start <= d <= end]


async def test_a_day_line_collects_the_numbers_streams_on_and_cancels_once():
	"""ibkrio's DayLine (2026-12-07, the gateway's snapshots on IB): ready once the last, close and volume came and
	the rest (or the grace after them); its values stream on; closed with one cancel, none after IB ended it."""
	from types import SimpleNamespace
	from brackfast_gateway.ibkrio.market_data import DayLine
	from brackfast_gateway.ibkrio.models.ib import Contract, TickPrice, TickSize
	from brackfast_gateway.ibkrio.protocol import Out

	sent, subs = [], {}
	client = SimpleNamespace(next_req_id=lambda: 7, is_ready=True, send=lambda *f: sent.append(f[0]),
		subscribe=lambda rid, cb, err: subs.__setitem__(rid, (cb, err)), unsubscribe=lambda rid: subs.pop(rid, None))
	line = DayLine(client, "AAPL", grace=0.05)
	line.open(Contract.stock("AAPL"))
	on_msg, on_err = subs[7]
	on_msg(TickPrice(7, 4, 101.0, None, 0))          # last
	on_msg(TickPrice(7, 9, 100.0, None, 0))          # previous close
	assert not line.ready
	on_msg(TickSize(7, 8, Decimal(5000)))            # volume: open / high / low and the quote still missing
	assert not line.ready and await line.wait(1.0)   # ... the grace
	snap = line.snapshot()
	assert (snap.latest_trade.price, snap.prev_daily_bar.close, snap.daily_bar.volume, snap.daily_bar.open) == \
		(101.0, 100.0, 5000.0, 0.0) and not snap.delayed
	on_msg(TickPrice(7, 68, 102.0, None, 0))         # a delayed last, later: the line streams on
	assert line.snapshot().latest_trade.price == 102.0 and line.snapshot().delayed
	line.close()
	line.close()
	assert sent == [Out.REQ_MKT_DATA, Out.CANCEL_MKT_DATA] and 7 not in subs

	ended = DayLine(client, "ZZZZ")
	ended.open(Contract.stock("ZZZZ"))
	subs[7][1](SimpleNamespace(code=200, message="No security definition"))
	assert ended.ready and ended.snapshot() is None
	ended.close()
	assert sent.count(Out.CANCEL_MKT_DATA) == 1      # IB ended it: no cancel


def test_decoding_a_scan_and_its_request():
	from brackfast_gateway.ibkrio.models.ib import ScannerData, ScannerParameters
	from brackfast_gateway.ibkrio.scanner import scan_fields
	d = Decoder(178)
	msg = d.decode([str(In.SCANNER_DATA), "3", "7", "2",
		"0", "265598", "AAPL", "STK", "", "0", "", "SMART", "USD", "AAPL", "NMS", "NMS", "", "", "", "",
		"1", "72063691", "BRK B", "STK", "", "0", "", "SMART", "USD", "BRK B", "NYSE", "BRK B", "", "", "", ""])
	assert type(msg) is ScannerData and msg.req_id == 7
	assert [(r.rank, r.contract.con_id, r.contract.symbol, r.contract.trading_class) for r in msg.rows] == \
		[(0, 265598, "AAPL", "NMS"), (1, 72063691, "BRK B", "BRK B")]
	assert d.decode([str(In.SCANNER_PARAMETERS), "1", "<ScanParameterResponse/>"]) == \
		ScannerParameters("<ScanParameterResponse/>")
	fields = scan_fields(9, "TOP_PERC_GAIN", {"priceAbove": 5, "volumeAbove": 1000000}, rows=20)
	assert fields[:6] == (Out.REQ_SCANNER_SUBSCRIPTION, 9, 20, "STK", "STK.US.MAJOR", "TOP_PERC_GAIN")
	assert fields[-2:] == ("priceAbove=5;volumeAbove=1000000;", "") and len(fields) == 25


class ScanClient:
	"""Answers a scan subscription with ``answer`` (a ScannerData's rows, or an error code), records what is sent."""

	def __init__(self, answer):
		self.answer, self.sent, self.subs, self.is_ready, self.n = answer, [], {}, True, 0

	async def connect(self):
		pass

	def next_req_id(self):
		self.n += 1
		return self.n

	def subscribe(self, req_id, on_msg, on_error):
		self.subs[req_id] = (on_msg, on_error)

	def unsubscribe(self, req_id):
		self.subs.pop(req_id, None)

	def send(self, *fields):
		from brackfast_gateway.ibkrio.models.ib import ScannerData
		self.sent.append(fields)
		if fields[0] == Out.REQ_SCANNER_SUBSCRIPTION:
			on_msg, on_error = self.subs[fields[1]]
			loop = asyncio.get_running_loop()
			if isinstance(self.answer, int):
				loop.call_soon(on_error, SimpleNamespace(code=self.answer, message="Scanner type is invalid"))
			elif self.answer is not None:
				loop.call_soon(on_msg, ScannerData(fields[1], self.answer))


async def test_a_scan_takes_the_first_list_and_cancels():
	from brackfast_gateway.ibkrio.errors import IBKRError
	from brackfast_gateway.ibkrio.models import Contract
	from brackfast_gateway.ibkrio.models.ib import ScanRow
	from brackfast_gateway.ibkrio.scanner import Scanner
	rows = [ScanRow(0, Contract(symbol="AAPL", sec_type="STK"))]
	client = ScanClient(rows)
	assert await Scanner(client).scan("TOP_PERC_GAIN", {"priceAbove": 5}) == rows
	assert client.sent[-1] == (Out.CANCEL_SCANNER_SUBSCRIPTION, 1, 1) and not client.subs
	client = ScanClient(162)                       # IB refused it: no cancel (the subscription has ended)
	with pytest.raises(IBKRError):
		await Scanner(client).scan("NO_SUCH")
	assert [f[0] for f in client.sent] == [Out.REQ_SCANNER_SUBSCRIPTION]
	client = ScanClient(None)                      # no answer: TimeoutError, cancelled
	with pytest.raises(TimeoutError):
		await Scanner(client).scan("TOP_PERC_GAIN", timeout=0.05)
	assert client.sent[-1][0] == Out.CANCEL_SCANNER_SUBSCRIPTION


async def test_no_bars_are_asked_before_a_symbols_first_bar():
	"""(2026-12-16) IB left some requests before a listing unanswered (SNDK's daily bars from July 2024, listed on 13
	February 2025): each cost 60 s. Its first bar (reqHeadTimeStamp, asked once) bounds what is asked."""
	from brackfast_gateway.ibkrio.models import BarsParams
	from brackfast_gateway.ibkrio.models.ib import HeadTimestamp
	head = datetime(2025, 2, 13, 9, tzinfo=timezone.utc)

	class Client:
		heads = 0

		async def collect(self, send, item=(), end=(), *, single=False, timeout=None):
			self.heads += 1
			return [HeadTimestamp(1, str(int(head.timestamp())))]

	class Contracts:
		async def contract(self, symbol):
			return SimpleNamespace(sec_type="STK", con_id=760250490, symbol=symbol, wire=lambda: ())

	data = MarketDataClient(Client(), Contracts())
	asked = []

	async def history(contract, end, span, size, what, rth):
		asked.append((end, span))
		return SimpleNamespace(bars=[])
	data._history = history
	before = BarsParams(symbols=["SNDK"], timeframe="1Day", start=datetime(2024, 7, 8, tzinfo=timezone.utc),
		end=datetime(2024, 8, 19, tzinfo=timezone.utc), limit=1500, feed=None)
	assert await data.get_stock_bars(before) == {"SNDK": []} and asked == []
	across = BarsParams(symbols=["SNDK"], timeframe="1Day", start=datetime(2024, 7, 8, tzinfo=timezone.utc),
		end=datetime(2025, 3, 1, tzinfo=timezone.utc), limit=1500, feed=None)
	await data.get_stock_bars(across)
	assert asked and all(end - span >= head - timedelta(days=1) for end, span in asked)
	assert data._client.heads == 1                           # asked once
