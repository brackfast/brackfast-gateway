"""Interactive Brokers in the gateway (ib.py, moved from Brackfast Orders' IB connector on 2026-12-07): ibkrio's orders
and fills as the protocol's, the requests the checked orders become, the symbol search, history through the bar cache,
and the gateway end to end over its websocket with a fake IB behind it. No IB Gateway."""
import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import aiohttp
import pytest

from brackfast_gateway.gateway import ib
from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.ibkrio.models import NewsArticle, TradeUpdate
from brackfast_gateway.ibkrio.models.ib import Contract, SymbolSample
from brackfast_gateway.ibkrio.orders import build_orders
from brackfast_gateway.protocol import (
	BarData, CancelOrder, Fill, GetBars, GetNews, Hello, News, Order, PROTOCOL_VERSION, Reply, SearchSymbols, Status,
	SubmitBracket, Symbols, Welcome,
)

from fake_ib import T0, FakeIBKR, ib_order
from test_gateway import Conn, free_port


def broker(client_id=31):
	ibkr = FakeIBKR(client_id=client_id)
	source = ib.IBSource(port=4002, client_id=client_id, ibkr=ibkr)
	sent, fills = [], []
	b = ib.IBBroker(source, on_order=sent.append, on_fill=lambda o, f: fills.append(f))
	ibkr.orders.on_trade_update(b._on_update)            # (start() does it)
	return b, ibkr, sent, fills


def order(id="b1", type="limit", role="entry", side="buy", **kw):
	return Order(id=id, symbol="SPY", side=side, type=type, qty=kw.pop("qty", 5.0), status="pending", role=role,
		tif=kw.pop("tif", "day"), **kw)


def test_bracket_roles_links_and_fills():
	b, ibkr, sent, fills = broker()
	b._publish(ib_order("900", "b1", limit_price=Decimal("600")))
	b._publish(ib_order("901", "b1.tp", parent="900", side="sell", status="held", limit_price=Decimal("650")))
	b._publish(ib_order("902", "b1.sl", type="stop", parent="900", side="sell", status="held", stop_price=Decimal("580")))
	orders = {m.id: m for m in sent}
	assert orders["b1"].role == "entry" and orders["b1"].leg_ids == ["b1.tp", "b1.sl"]
	assert (orders["b1.tp"].role, orders["b1.tp"].parent_id, orders["b1.tp"].status) == ("take_profit", "b1", "held")
	assert orders["b1.sl"].role == "stop_loss" and orders["b1.sl"].stop_price == 580
	assert b._ib_id("b1.sl") == "902" and orders["b1"].origin == "gateway" and orders["b1"].broker_id == "900"

	n = len(sent)
	b._publish(ib_order("900", "b1", limit_price=Decimal("600")))             # unchanged: nothing sent
	assert len(sent) == n

	filled = ib_order("900", "b1", status="filled", limit_price=Decimal("600"), filled_qty=Decimal(1),
		filled_avg_price=Decimal("599.9"))
	update = TradeUpdate(event="fill", order=filled, timestamp=T0, execution_id="e1", price=Decimal("599.9"), qty=Decimal(1))
	b._on_update(update)
	b._on_update(update)                                                    # the same execution again
	assert len(fills) == 1 and fills[0].order_id == "b1" and fills[0].role == "entry" and fills[0].price == 599.9
	b._publish(ib_order("900", "b1", status="new", limit_price=Decimal("600")))     # late older state: ignored
	assert b.orders["b1"].status == "filled"


def test_other_clients_orders_are_external():
	b, ibkr, sent, fills = broker()
	b._publish(ib_order("777", "", client_id=0))
	assert (sent[-1].id, sent[-1].origin) == ("777", "external")
	b._publish(ib_order("778", "app-1", client_id=78))                      # another client: its reference, external
	assert (sent[-1].id, sent[-1].origin) == ("app-1", "external")


def test_bracket_request_entry_types():
	types = []
	tp, sl = order("b1.tp", role="take_profit", side="sell", limit_price=110.0), \
		order("b1.sl", "stop", role="stop_loss", side="sell", stop_price=95.0)
	for kind, kw in (("market", {}), ("limit", {"limit_price": 100.0}), ("stop", {"stop_price": 101.0}),
			("stop_limit", {"stop_price": 101.0, "limit_price": 101.05})):
		parent, tpo, slo = build_orders(ib.bracket_request(order("b1", kind, **kw), tp, sl, None), "DU1")
		types.append((parent.order_type, parent.lmt_price, parent.aux_price))
		assert (tpo.order_ref, slo.order_ref, slo.transmit) == ("b1.tp", "b1.sl", True)
	assert types == [("MKT", None, None), ("LMT", Decimal("100.0"), None), ("STP", None, Decimal("101.0")),
		("STP LMT", Decimal("101.05"), Decimal("101.0"))]
	_parent, _tp, slo = build_orders(ib.bracket_request(order("b2", "limit", limit_price=100.0), tp, sl, 94.5), "DU1")
	assert (slo.order_type, slo.lmt_price, slo.aux_price) == ("STP LMT", Decimal("94.5"), Decimal("95.0"))


def test_oco_request():
	tp = order("x1", role="take_profit", side="sell", limit_price=610.0, tif="gtc")
	sl = order("x1.sl", "stop", role="stop_loss", side="sell", stop_price=590.0, tif="gtc")
	tpo, slo = build_orders(ib.oco_request(tp, sl, None), "DU1")
	assert (tpo.action, tpo.order_type, tpo.lmt_price, tpo.order_ref) == ("SELL", "LMT", Decimal("610.0"), "x1")
	assert (slo.action, slo.order_type, slo.aux_price, slo.order_ref) == ("SELL", "STP", Decimal("590.0"), "x1.sl")
	assert tpo.oca_group == slo.oca_group == "oca-x1" and tpo.oca_type == slo.oca_type == 1
	assert tpo.transmit and slo.transmit                 # an OCA group has no parent: each order transmits


def test_single_requests():
	for kind, kw, ib_type in (("market", {}, "MKT"), ("limit", {"limit_price": 99.0}, "LMT"),
			("stop", {"stop_price": 101.0}, "STP"), ("stop_limit", {"stop_price": 101.0, "limit_price": 101.5}, "STP LMT")):
		(o,) = build_orders(ib.single_request(order("s1", kind, role="simple", **kw), extended_hours=kind == "limit"), "DU1")
		assert (o.order_type, o.order_ref) == (ib_type, "s1")
		assert o.outside_rth == (kind == "limit")


async def test_submit_keeps_the_sending_client_and_cancels_an_oco_with_its_partner():
	b, ibkr, sent, fills = broker()
	entry = order("b1", limit_price=600.0, origin="orders")
	tp = order("b1.tp", role="take_profit", side="sell", limit_price=650.0, origin="orders")
	sl = order("b1.sl", "stop", role="stop_loss", side="sell", stop_price=580.0, origin="orders")
	assert await b.submit_bracket(entry, tp, sl, None) is None
	assert {o.id: o.origin for o in b.orders.values()} == {"b1": "orders", "b1.tp": "orders", "b1.sl": "orders"}
	assert b.orders["b1"].leg_ids == ["b1.tp", "b1.sl"]
	ibkr.trading.reject = "Order rejected - reason: no permissions"
	assert "no permissions" in await b.submit_order(order("s1", role="simple", limit_price=1.0))
	ibkr.trading.reject = None

	tp = order("x1", role="take_profit", side="sell", limit_price=610.0)
	sl = order("x1.sl", "stop", role="stop_loss", side="sell", stop_price=590.0)
	assert await b.submit_oco(tp, sl, None) is None
	assert (b.orders["x1"].role, b.orders["x1"].leg_ids) == ("take_profit", ["x1.sl"])
	assert (b.orders["x1.sl"].role, b.orders["x1.sl"].parent_id) == ("stop_loss", "x1")
	ibkr.trading.calls.clear()
	assert await b.cancel(b.orders["x1.sl"]) is None
	assert ibkr.trading.calls == [f"cancel {b._ib_id('x1.sl')}", f"cancel {b._ib_id('x1')}"]
	assert b.orders["x1"].status == b.orders["x1.sl"].status == "canceled"
	assert await b.cancel(b.orders["x1"]) == "already canceled"
	assert await b.replace(b.orders["b1.tp"], qty=None, limit_price=655.0, stop_price=None) is None
	assert b.orders["b1.tp"].limit_price == 655.0


async def test_a_partly_filled_entry_cancelled_keeps_its_exits_for_the_shares_bought():
	"""IB sizes a bracket's exits to its entry's filled quantity and keeps them when the entry's rest is cancelled
	(paper test 2026-12-09, IB-PARTIAL-BRACKETS.md): the gateway publishes each new quantity and cancels the entry
	alone."""
	b, ibkr, sent, fills = broker()
	entry = order("b1", limit_price=600.0, qty=30.0)
	tp = order("b1.tp", role="take_profit", side="sell", limit_price=650.0, qty=30.0)
	sl = order("b1.sl", "stop", role="stop_loss", side="sell", stop_price=580.0, qty=30.0)
	assert await b.submit_bracket(entry, tp, sl, None) is None
	e_id, tp_id, sl_id = (b._ib_id(i) for i in ("b1", "b1.tp", "b1.sl"))
	ibkr.orders.report("partial_fill", ibkr.trading.set(e_id, status="partially_filled", filled_qty=Decimal(10),
		filled_avg_price=Decimal(600)), execution_id="e1", price=Decimal(600), qty=Decimal(10))
	for leg, status in ((tp_id, "new"), (sl_id, "held")):
		ibkr.orders.report("replaced", ibkr.trading.set(leg, qty=Decimal(10), status=status))
	assert (b.orders["b1"].filled_qty, b.orders["b1.tp"].qty, b.orders["b1.sl"].qty) == (10, 10, 10)
	assert [f.qty for f in fills] == [10]
	ibkr.trading.calls.clear()
	assert await b.cancel(b.orders["b1"]) is None
	assert ibkr.trading.calls == [f"cancel {e_id}"]                          # the entry alone
	assert b.orders["b1"].status == "canceled" and b.orders["b1"].filled_qty == 10
	assert [(b.orders[i].status, b.orders[i].qty) for i in ("b1.tp", "b1.sl")] == [("open", 10), ("held", 10)]


async def test_flatten_cancels_first_then_closes_every_position():
	b, ibkr, sent, fills = broker()
	b._publish(ibkr.trading.orders.setdefault("960", ib_order("960", "f1", limit_price=Decimal("600"))))
	pos = lambda symbol, qty, side: SimpleNamespace(symbol=symbol, qty=Decimal(qty), side=side, avg_entry_price=1,
		current_price=1, market_value=1, unrealized_pl=0)
	ibkr.trading.positions = [pos("SPY", 2, "long"), pos("QQQ", 1, "short"), pos("IWM", 0, "long")]
	inner = ibkr.trading.close_position

	async def close_position(symbol):
		if symbol == "QQQ":
			ibkr.trading.calls.append(f"close {symbol}")
			raise ValueError("no shares to borrow")
		return await inner(symbol)
	ibkr.trading.close_position = close_position
	with pytest.raises(RuntimeError, match="QQQ: no shares to borrow"):
		await b.flatten()
	assert ibkr.trading.calls == ["cancel all", "close SPY", "close QQQ"]     # a failure does not stop the others
	assert b._positions["QQQ"].qty == -1


async def test_symbol_search_paced_newest_wins_us_stocks_only(monkeypatch):
	monkeypatch.setattr(ib, "SEARCH_GAP", 0.2)
	ibkr = FakeIBKR()
	asked = []

	async def search(pattern):
		asked.append((pattern, asyncio.get_running_loop().time()))
		return [SymbolSample(Contract(con_id=1, symbol="AAPL", sec_type="STK", primary_exchange="NASDAQ", currency="USD"),
				[], "APPLE INC"),
			SymbolSample(Contract(con_id=2, symbol="AAPL", sec_type="STK", primary_exchange="MEXI", currency="MXN"), [], "APPLE"),
			SymbolSample(Contract(con_id=3, symbol="AAPL", sec_type="IND", currency="USD"), [], "an index"),
			SymbolSample(Contract(con_id=4, symbol="BRK B", sec_type="STK", primary_exchange="NYSE", currency="USD"), [],
				"BERKSHIRE HATHAWAY INC-CL B"),
			SymbolSample(Contract(con_id=5, symbol="AA", sec_type="STK", primary_exchange="NYSE", currency="USD"), [], "ALCOA")]
	ibkr.contracts = SimpleNamespace(search=search)
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr))
	found = await market.search_symbols("a", 10)
	# US stocks only, once per symbol: the symbol starting with it first (shorter first), then IB's order
	assert [a.symbol for a in found] == ["AA", "AAPL", "BRK.B"]
	assert found[1].name == "APPLE INC" and found[1].exchange == "NASDAQ"
	typed = [asyncio.create_task(market.search_symbols(q, 10)) for q in ("ap", "app", "appl")]   # typed fast
	answers = await asyncio.gather(*typed)
	assert answers[0] is None and answers[1] is None and answers[2] is not None     # only the newest asked, after the gap
	assert [p for p, _ in asked] == ["A", "APPL"] and asked[1][1] - asked[0][1] >= 0.19
	assert [a.symbol for a in await market.search_symbols("A ", 2)] == ["AA", "AAPL"]   # asked before: kept, no search
	assert len(asked) == 2


def test_symbol_search_us_listings_and_share_classes_first():
	def stk(symbol, exchange, name=""):
		return SymbolSample(Contract(symbol=symbol, sec_type="STK", primary_exchange=exchange, currency="USD"), [], name)

	found = ib.us_stocks([stk("BRKR", "NASDAQ"), stk("BRKY", "LSEETF"), stk("BRK B", "NYSE", "BERKSHIRE HATHAWAY INC-CL B"),
		stk("AAPLUSD", "EBS"), stk("BRK A", "NYSE"), stk("BRKH", "NASDAQ")], "BRK")
	assert [a.symbol for a in found] == ["BRK.B", "BRK.A", "BRKR", "BRKH"]      # London's ETF, EBS' token left out


def test_history_requests_at_once_by_port():
	"""IB Gateway answers several history requests at a time, TWS (its own ports) one."""
	assert ib.history_at_once(4002) == ib.history_at_once(4001) == ib.HISTORY_AT_ONCE > 1
	assert ib.history_at_once(7497) == ib.history_at_once(7496) == 1
	assert ib.IBSource(port=4002).ibkr.data.max_concurrent == ib.HISTORY_AT_ONCE
	assert ib.IBSource(port=7497).ibkr.data.max_concurrent == 1


async def test_a_live_account_is_refused_on_paper():
	source = ib.IBSource(ibkr=FakeIBKR(account="U1234567"))
	with pytest.raises(RuntimeError, match="not a paper account"):
		await source.open()
	assert source.ibkr.opened == 0

	class Refusing(FakeIBKR):
		async def open(self):
			raise RuntimeError("account U1234567 is not configured for paper")
	with pytest.raises(RuntimeError, match="not logged in to a paper account") as info:
		await ib.IBSource(ibkr=Refusing()).open()
	assert "U1234567" not in str(info.value)


class _FakeData:
	"""ibkrio's get_stock_bars over made-up 5m bars: the newest ``limit`` within start .. end, oldest first."""
	def __init__(self, bars):
		self.bars, self.asked, self.error, self.rth = bars, [], None, []

	async def get_stock_bars(self, params, **_kw):
		self.asked.append((params.start, params.end, params.limit))
		self.rth.append(params.rth)
		if self.error:
			raise self.error
		rows = [b for b in self.bars if params.start <= b.timestamp <= params.end]
		return {params.symbols[0]: rows[-params.limit:]}


def _history_market(tmp_path, bar_cache="here"):
	from brackfast_gateway.barcache import BarCache
	now = ib._now().replace(second=0, microsecond=0)
	now -= timedelta(minutes=now.minute % 5)
	bars = [SimpleNamespace(timestamp=now - timedelta(minutes=5 * i), open=100.0 + i, high=101.0 + i, low=99.0 + i,
		close=100.5 + i, volume=1000.0) for i in range(3000, -1, -1)]
	cache = BarCache(tmp_path, clock=ib.cache_clock) if bar_cache == "here" else bar_cache
	ibkr = FakeIBKR()
	data = ibkr.data = _FakeData(bars)
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr), cache=cache)
	return market, data, bars


async def test_history_comes_from_the_bar_cache_the_second_time(tmp_path):
	market, data, bars = _history_market(tmp_path)
	first = await market.get_bars(GetBars(request_id=1, symbol="spy", timeframe="5m", limit=500))
	assert [b.ts for b in first.bars] == [b.timestamp for b in bars[-500:]] and first.name == "SPY Inc"
	assert len(data.asked) == 1
	# an older page: asked once, then from the file, the same bars
	end = first.bars[0].ts - timedelta(seconds=1)
	older = await market.get_bars(GetBars(request_id=2, symbol="SPY", timeframe="5m", limit=1500, end=end))
	asked = len(data.asked)
	again = await market.get_bars(GetBars(request_id=3, symbol="SPY", timeframe="5m", limit=1500, end=end))
	assert len(older.bars) == 1500 and older.bars[-1].ts < first.bars[0].ts
	assert again.bars == older.bars and len(data.asked) == asked
	# the first page again: IB is asked only for the newest bars, not kept yet
	data.asked.clear()
	newest = await market.get_bars(GetBars(request_id=4, symbol="SPY", timeframe="5m", limit=500))
	assert newest.bars == first.bars and len(data.asked) == 1
	lo, hi, _n = data.asked[0]
	assert hi - lo < timedelta(hours=2)
	await market.stop()


async def test_history_errors_and_a_broken_cache(tmp_path):
	from brackfast_gateway.barcache import BarCache
	# IB's own error: its text, and IB is not asked a second time
	market, data, bars = _history_market(tmp_path)
	data.error = RuntimeError("No market data permissions")
	out = await market.get_bars(GetBars(request_id=1, symbol="SPY", timeframe="5m", limit=500))
	assert out.bars == [] and "permissions" in out.text and len(data.asked) == 1
	await market.stop()
	# a cache that cannot be used (its folder is a file): the bars come from IB all the same
	blocked = tmp_path / "file"
	blocked.write_text("x")
	market, data, bars = _history_market(tmp_path, BarCache(blocked))
	out = await market.get_bars(GetBars(request_id=2, symbol="SPY", timeframe="5m", limit=500))
	assert len(out.bars) == 500 and not out.text
	# no cache at all
	market, data, bars = _history_market(tmp_path, None)
	out = await market.get_bars(GetBars(request_id=3, symbol="SPY", timeframe="5m", limit=500))
	assert len(out.bars) == 500 and len(data.asked) == 1
	out = await market.get_bars(GetBars(request_id=4, symbol="SPY", timeframe="7m", limit=5))
	assert out.bars == [] and "timeframe" in out.text


async def test_fewer_intraday_bars_are_checked_before_the_cache_keeps_them(tmp_path):
	"""IB answering with less than it has: the time before the oldest bar is asked too, the cache has no hole."""
	market, data, bars = _history_market(tmp_path)
	inner = data.get_stock_bars
	wall = bars[-200].timestamp

	async def short(params, **kw):
		out = await inner(params, **kw)
		if params.end > wall:                            # nothing across the wall in one answer
			out = {s: [b for b in rows if b.timestamp >= wall] for s, rows in out.items()}
		return out
	data.get_stock_bars = short
	first = await market.get_bars(GetBars(request_id=1, symbol="SPY", timeframe="5m", limit=500))
	assert [b.ts for b in first.bars] == [b.timestamp for b in bars[-500:]] and len(data.asked) == 2
	again = await market.get_bars(GetBars(request_id=2, symbol="SPY", timeframe="5m", limit=500))
	assert again.bars == first.bars
	await market.stop()


async def test_daily_bars_of_the_regular_session_and_kept_apart(tmp_path):
	"""Bars of a day or longer from IB's regular session (useRTH), as Alpaca's; intraday bars of all hours. In the
	cache the regular ones under "1D rth": daily bars of all hours kept before are not read again."""
	assert ib.regular_only(timedelta(days=1)) and ib.regular_only(timedelta(days=7))
	assert not ib.regular_only(timedelta(hours=1))
	market, data, bars = _history_market(tmp_path)
	await market.get_bars(GetBars(request_id=1, symbol="SPY", timeframe="5m", limit=10))
	assert data.rth == [False]
	cache = market.cache
	day = bars[-1].timestamp.replace(hour=5, minute=0) - timedelta(days=30)
	old = [BarData(day + timedelta(days=k), 1.0, 1.0, 1.0, 1.0, 1.0) for k in range(20)]

	async def kept(lo, hi, n):
		return list(reversed(old))[:n]
	await cache.get("ib", "SPY", "1D", timedelta(days=1), old[0].ts, old[-1].ts, 20, kept)
	data.rth.clear()
	data.bars = [SimpleNamespace(timestamp=b.ts, open=2.0, high=2.0, low=2.0, close=2.0, volume=2.0) for b in old]
	out = await market.get_bars(GetBars(request_id=2, symbol="SPY", timeframe="1D", start=old[0].ts, end=old[-1].ts,
		limit=20))
	assert data.rth and all(data.rth) and out.bars and {b.close for b in out.bars} == {2.0}
	await market.stop()


async def test_quotes_throttled_and_bars_counted_per_subscriber():
	from brackfast_gateway.ibkrio.models import Bar as IBBar, Quote as IBQuote
	ibkr = FakeIBKR()
	published = []
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr), quote_interval=0.05,
		publish=lambda kind, symbol, msg: published.append((kind, msg)))
	await market.start()
	market.add(["SPY"], quotes=True, bars=True)
	market.add(["SPY"], quotes=True, bars=False)
	assert ibkr.stocks.subscribed == {("quotes", "SPY"), ("bars", "SPY")}
	for price in (1.0, 2.0, 3.0):
		ibkr.stocks.emit(IBQuote(symbol="SPY", timestamp=T0, bid_price=price, ask_price=price + 0.01, bid_size=1,
			ask_size=1))
	ibkr.stocks.emit(IBBar(symbol="SPY", timestamp=T0, open=1, high=2, low=0.5, close=1.5, volume=100))
	await asyncio.sleep(0.12)
	quotes = [m for k, m in published if k == "quote"]
	assert [q.bid for q in quotes] == [3.0]                     # the newest only
	assert [m.complete for k, m in published if k == "bar"] == [True]
	market.remove(["SPY"], quotes=True, bars=True)
	assert ibkr.stocks.subscribed == {("quotes", "SPY")}        # one client still wants its quotes
	market.remove(["SPY"], quotes=True, bars=False)
	assert ibkr.stocks.subscribed == set() and market.symbols == 0
	# no news providers, sectors off: no earnings, no sectors
	assert market.features == ("assets", "snapshots", "scanner", "symbol_search")
	await market.stop()


async def test_news():
	ibkr = FakeIBKR()
	ibkr.data.news = [NewsArticle(id="x", headline="Both", created_at=datetime(2026, 11, 27, 18, tzinfo=timezone.utc),
		symbols=["AAPL"], source="DJ-N")]
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr))
	await market.start()
	assert "news" in market.features
	(item,) = await market.get_news(["AAPL"], 10, None)
	assert (item.id, item.headline, item.source, item.symbols) == ("x", "Both", "DJ-N", ["AAPL"])
	await market.stop()


async def test_news_are_kept():
	"""A symbol's headlines asked again: kept ones within NEWS_FRESH, later only the newest asked from IB, and the
	kept ones where IB gives no answer (IB took 1 to 10 s for the same question, sometimes it did not answer)."""
	day = datetime(2026, 12, 7, tzinfo=timezone.utc)

	def story(n: int, hour: int) -> NewsArticle:
		return NewsArticle(id=f"n{n}", headline=f"Story {n}", created_at=day + timedelta(hours=hour), symbols=["NVDA"], source="DJ-N")
	ibkr = FakeIBKR()
	ibkr.data.news = [story(2, 12), story(1, 10)]
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr))
	await market.start()
	calls = ibkr.data.news_calls
	first = await market._news_through(["NVDA"], 50, day, 100.0)
	assert [n.id for n in first] == ["n2", "n1"] and len(calls) == 1
	# again at once, also a shorter span: no request
	assert [n.id for n in await market._news_through(["nvda"], 50, day, 110.0)] == ["n2", "n1"]
	assert [n.id for n in await market._news_through(["NVDA"], 50, day + timedelta(hours=11), 120.0)] == ["n2"]
	assert len(calls) == 1
	# later: only from shortly before the newest kept one on
	ibkr.data.news.insert(0, story(3, 13))
	assert [n.id for n in await market._news_through(["NVDA"], 50, day, 200.0)] == ["n3", "n2", "n1"]
	assert len(calls) == 2 and calls[-1][2] == day + timedelta(hours=12) - ib.NEWS_OVERLAP
	# IB does not answer: the kept ones
	ibkr.data.news_fails = True
	assert [n.id for n in await market._news_through(["NVDA"], 50, day, 300.0)] == ["n3", "n2", "n1"]
	# a longer span than kept: all of it asked; nothing kept for another symbol: the error
	with pytest.raises(TimeoutError):
		await market._news_through(["AMZN"], 50, day, 300.0)
	ibkr.data.news_fails = False
	ibkr.data.news.append(story(0, -30))
	older = await market._news_through(["NVDA"], 50, day - timedelta(days=2), 310.0)
	assert [n.id for n in older] == ["n3", "n2", "n1", "n0"] and calls[-1][2] == day - timedelta(days=2)
	# as many as asked for: there may be more, so that answer is not taken as all there is
	assert [n.id for n in await market._news_through(["TSLA"], 2, day, 400.0)] == ["n3", "n2"]
	n = len(calls)
	await market._news_through(["TSLA"], 2, day, 401.0)
	assert len(calls) == n + 1
	await market.stop()


# -- end to end ----------------------------------------------------------------------------

@pytest.fixture
async def ib_gateway(tmp_path):
	ibkr = FakeIBKR()
	ibkr.data.news = [NewsArticle(id="n1", headline="SPY up", created_at=T0, symbols=["SPY"], source="BRFG")]
	ibkr.samples = [SymbolSample(Contract(con_id=1, symbol="SPY", sec_type="STK", primary_exchange="ARCA",
		currency="USD"), [], "SPDR S&P 500 ETF TRUST")]
	source = ib.IBSource(ibkr=ibkr)
	core = GatewayCore(market=ib.IBMarket(source), broker=ib.IBBroker(source), port=free_port())
	await core.start()
	session = aiohttp.ClientSession()

	async def connect() -> Conn:
		ws = await session.ws_connect(f"ws://127.0.0.1:{core.port}/")
		conn = Conn(ws)
		await conn.send(Hello(protocol=PROTOCOL_VERSION, client="test"))
		return conn

	yield core, ibkr, connect
	await session.close()
	await core.stop()


async def test_a_client_there_before_the_start_is_over_gets_the_whole_welcome():
	"""A client that started the gateway connects while it starts: its Welcome waits until the account and the
	features are known (it said no news to Brackfast Charts, which then showed none until a reconnect)."""
	ibkr = FakeIBKR()
	ibkr.data.news = [NewsArticle(id="n1", headline="SPY up", created_at=T0, symbols=["SPY"], source="BRFG")]
	asked, go = asyncio.Event(), asyncio.Event()
	providers = ibkr.data.get_news_providers

	async def slow(timeout: float = 5.0, fresh: bool = False):
		asked.set()
		await go.wait()
		return await providers(timeout)
	ibkr.data.get_news_providers = slow
	source = ib.IBSource(ibkr=ibkr)
	core = GatewayCore(market=ib.IBMarket(source), broker=ib.IBBroker(source), port=free_port())
	start = asyncio.create_task(core.start())
	await asked.wait()
	async with aiohttp.ClientSession() as session:
		conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
		await conn.send(Hello(protocol=PROTOCOL_VERSION, client="early"))
		await asyncio.sleep(0.05)
		assert not core.clients                   # no Welcome yet
		go.set()
		await start
		welcome = await conn.wait(lambda m: isinstance(m, Welcome))
		assert "news" in welcome.features and welcome.account == "DU123456"
		status = await conn.wait(lambda m: isinstance(m, Status))
		assert status.state == "ready"
	await core.stop()


async def test_the_gateway_on_ib(ib_gateway):
	core, ibkr, connect = ib_gateway
	conn = await connect()
	welcome = await conn.wait(lambda m: isinstance(m, Welcome))
	assert (welcome.broker, welcome.environment, welcome.account) == ("ibkr", "paper", "DU123456")
	assert welcome.features.count("symbol_search") == 1 and "news" in welcome.features
	status = await conn.wait(lambda m: isinstance(m, Status))
	assert status.state == "ready" and status.trading_connected

	await conn.send(SubmitBracket(id="b1", symbol="spy", side="buy", qty=2, limit_price=500.0, take_profit=550,
		stop_loss=480))
	reply = await conn.wait(lambda m: isinstance(m, Reply) and m.id == "b1")
	assert reply.ok, reply.text
	entry = await conn.wait(lambda m: isinstance(m, Order) and m.id == "b1" and m.leg_ids)
	assert entry.origin == "test" and entry.leg_ids == ["b1.tp", "b1.sl"]
	assert ibkr.trading.calls == ["submit b1"]
	await conn.send(CancelOrder(id="b1"))
	assert (await conn.wait(lambda m: isinstance(m, Reply) and m.id == "b1" and m is not reply)).ok
	await conn.wait(lambda m: isinstance(m, Order) and m.id == "b1" and m.status == "canceled")

	await conn.send(SearchSymbols(request_id=7, query="sp", limit=5))
	found = await conn.wait(lambda m: isinstance(m, Symbols) and m.request_id == 7)
	assert [a.symbol for a in found.assets] == ["SPY"]
	await conn.send(GetNews(request_id=8, symbols=["SPY"], limit=5))
	news = await conn.wait(lambda m: isinstance(m, News) and m.request_id == 8)
	assert [n.headline for n in news.items] == ["SPY up"] and not news.text


async def test_the_days_executions_come_as_fills_to_each_client():
	"""After a start (2026-12-15: the charts showed no markers for the day's trades): IB's executions of the day come
	as fills, once each, to a client there and to one connecting later; older days' are not sent."""
	from brackfast_gateway.ibkrio.models.ib import Execution
	ibkr = FakeIBKR()
	now = datetime.now(timezone.utc).replace(microsecond=0)
	spy = Contract(con_id=1, symbol="QQQ", sec_type="STK", currency="USD")

	def ex(exec_id, side, shares, price, at):
		return Execution(req_id=1, contract=spy, exec_id=exec_id, time=at, account="DU123456", exchange="ISLAND",
			side=side, shares=Decimal(shares), price=price, perm_id=555, client_id=31, order_id=7, liquidation=0,
			cum_qty=Decimal(shares), avg_price=price, order_ref="")

	async def executions():
		return [ex("e1", "BOT", 40, 632.64, now - timedelta(minutes=30)), ex("e2", "SLD", 40, 633.65, now - timedelta(minutes=5)),
			ex("e2", "SLD", 40, 633.65, now - timedelta(minutes=5))]           # (the same twice: once)
	ibkr.trading.get_executions = executions
	source = ib.IBSource(ibkr=ibkr)
	core = GatewayCore(market=ib.IBMarket(source), broker=ib.IBBroker(source), port=free_port())
	await core.start()
	try:
		async with aiohttp.ClientSession() as session:
			conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
			await conn.send(Hello(protocol=PROTOCOL_VERSION, client="later"))
			first = await conn.wait(lambda m: isinstance(m, Fill))
			second = await conn.wait(lambda m: isinstance(m, Fill) and m is not first)
			assert (first.side, first.qty, first.price, first.symbol) == ("buy", 40.0, 632.64, "QQQ")
			assert (second.side, second.price) == ("sell", 633.65) and len(core.fills) == 2
	finally:
		await core.stop()


async def test_the_paper_trading_notice_not_clicked_yet_is_said_so():
	"""(2026-12-16) IB Gateway after a paper login drops each API connection until its paper trading notice is
	accepted (error 10141). Said as what to do, not as "cannot reach"; connected once it is clicked."""
	from brackfast_gateway.ibkrio.errors import IBKRError

	class Notice:
		account = "DU1234567"
		tries = 0

		async def open(self):
			self.tries += 1
			if self.tries < 3:
				raise IBKRError(10141, "Paper trading disclaimer must first be accepted for API connection.", -1)

	ibkr = Notice()
	source = ib.IBSource(port=4002, ibkr=ibkr)
	said = []

	async def no_wait(awaitable, timeout):
		awaitable.close()
		raise TimeoutError
	real = asyncio.wait_for
	asyncio.wait_for = no_wait
	try:
		await source.open(said.append)
	finally:
		asyncio.wait_for = real
	assert ibkr.tries == 3 and said == ["IB Gateway / TWS: accept the paper trading notice in its window, then it connects"] * 2


async def test_ib_gateway_not_running_is_said_in_one_short_line():
	"""(2026-12-18) Nothing listening on the port: the apps showed "gateway not reachable at ...: ConnectionRefusedError(22,
	'The remote computer refused ...', None, 1225, None)" across a chart. Now one short line; the details in the log."""
	import socket
	from brackfast_gateway.ibkrio.connection import IBClient, NotRunning
	with socket.socket() as s:                   # a port nothing listens on
		s.bind(("127.0.0.1", 0))
		port = s.getsockname()[1]
	client = IBClient("127.0.0.1", port, 31)
	try:
		await client.connect()
	except NotRunning as exc:
		assert str(exc) == "IB Gateway / TWS not running"
	else:
		raise AssertionError("connected to nothing")

	class Down:
		account = "DU1234567"
		tries = 0

		async def open(self):
			self.tries += 1
			if self.tries < 2:
				raise NotRunning("IB Gateway / TWS not running")

	said = []

	async def no_wait(awaitable, timeout):
		awaitable.close()
		raise TimeoutError
	real = asyncio.wait_for
	asyncio.wait_for = no_wait
	try:
		await ib.IBSource(port=4002, ibkr=Down()).open(said.append)
	finally:
		asyncio.wait_for = real
	assert said == ["IB Gateway / TWS not running? No answer at 127.0.0.1:4002; trying again"]


async def test_the_status_says_ib_gateway_is_not_reached_until_it_is(monkeypatch):
	"""(2026-12-22) IB Gateway not running: the gateway runs, a client gets its Welcome after START_WAIT, and Brackfast
	Charts showed "IBKR Paper" in green. The status says why it waits (``text``, state starting, no trade updates);
	once IB Gateway answers: ready, trade updates connected, the text cleared, and the Welcome sent again with the
	account and the features."""
	from brackfast_gateway.gateway import core as core_mod
	from brackfast_gateway.ibkrio.connection import NotRunning
	monkeypatch.setattr(core_mod, "START_WAIT", 0.05)
	ibkr = FakeIBKR()
	ibkr.data.news = [NewsArticle(id="n1", headline="SPY up", created_at=T0, symbols=["SPY"], source="BRFG")]
	up = asyncio.Event()
	opened = ibkr.open

	async def open_once_up():
		if not up.is_set():
			raise NotRunning("IB Gateway / TWS not running")
		await opened()
	ibkr.open = open_once_up
	source = ib.IBSource(port=4002, ibkr=ibkr)
	core = GatewayCore(market=ib.IBMarket(source), broker=ib.IBBroker(source), port=free_port())
	start = asyncio.create_task(core.start())
	try:
		for _ in range(100):
			await asyncio.sleep(0.01)
			if core._runner is not None and core.status.text:
				break
		async with aiohttp.ClientSession() as session:
			conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
			await conn.send(Hello(protocol=PROTOCOL_VERSION, client="early"))
			welcome = await conn.wait(lambda m: isinstance(m, Welcome))
			assert welcome.broker == "ibkr" and welcome.account == "" and "news" not in welcome.features
			status = await conn.wait(lambda m: isinstance(m, Status))
			assert status.state == "starting" and not status.trading_connected
			assert status.text == "IB Gateway / TWS not running? No answer at 127.0.0.1:4002; trying again"
			up.set()                                 # IB Gateway started: the next try (1 s later) connects
			ready = await conn.wait(lambda m: isinstance(m, Status) and m.state == "ready", timeout=5)
			assert ready.trading_connected and ready.text == ""
			# and a second Welcome, now with the account and IB's features (news: before, none until a restart)
			again = await conn.wait(lambda m: isinstance(m, Welcome) and m is not welcome)
			assert again.account == "DU123456" and "news" in again.features
		await start
	finally:
		await core.stop()


async def test_ib_gateway_closed_later_says_the_trade_updates_are_down(ib_gateway):
	"""(2026-12-22) IB Gateway closed while all ran: the gateway's window said disconnected, Charts' light stayed green.
	The status was sent from the client's disconnect, before the orders stream counted itself down. Now from the
	stream's own: trading_connected false, and true again once ibkrio has reconnected."""
	core, ibkr, connect = ib_gateway
	conn = await connect()
	await conn.wait(lambda m: isinstance(m, Status) and m.trading_connected)
	ibkr.orders.lose()
	down = await conn.wait(lambda m: isinstance(m, Status) and not m.trading_connected)
	assert down.state == "ready"
	conn.got.clear()                             # (wait looks from the first message on)
	ibkr.orders.regain()
	await conn.wait(lambda m: isinstance(m, Status) and m.trading_connected)



async def test_ib_gateway_started_again_asks_the_news_providers_anew(ib_gateway):
	"""(2026-12-23) IB Gateway closed and started again: the news providers stayed what they were at the start. Now
	asked again once ibkrio is ready again; changed features: the clients get the whole Welcome again."""
	from brackfast_gateway.ibkrio.models import StreamReady
	core, ibkr, connect = ib_gateway
	conn = await connect()
	first = await conn.wait(lambda m: isinstance(m, Welcome))
	assert "news" in first.features
	news, ibkr.data.news = ibkr.data.news, []    # started again on an account without a news provider
	ibkr.stocks.emit(StreamReady(url="x"))
	again = await conn.wait(lambda m: isinstance(m, Welcome) and m is not first)
	assert "news" not in again.features and again.account == first.account
	ibkr.data.news = news
	ibkr.stocks.emit(StreamReady(url="x"))
	third = await conn.wait(lambda m: isinstance(m, Welcome) and m is not first and m is not again)
	assert "news" in third.features
	conn.got.clear()
	ibkr.stocks.emit(StreamReady(url="x"))              # nothing changed: no Welcome
	await asyncio.sleep(0.2)
	assert not any(isinstance(m, Welcome) for m in conn.got)

async def test_quit_while_waiting_for_ib_gateway_stops_at_once():
	"""(2026-12-18) Quit while IB Gateway was not running waited until the try to connect came back, which waited
	behind the market data's tries (about 2 s each on Windows): a minute or more. Now the try is given up."""
	class Stuck:
		account = ""

		async def open(self):
			await asyncio.sleep(3600)

		async def close(self):
			pass

	source = ib.IBSource(port=4002, ibkr=Stuck())
	opening = asyncio.ensure_future(source.open())
	await asyncio.sleep(0.05)
	await source.close()
	try:
		await asyncio.wait_for(opening, 1)
	except RuntimeError as exc:
		assert str(exc) == "stopped"
	else:
		raise AssertionError("opened")


async def test_a_reset_while_closing_is_not_logged_as_an_error():
	"""(2026-12-16) Windows' loop logged WinError 10054 in _call_connection_lost as an ERROR with a traceback."""
	from brackfast_gateway.ibkrio.connection import quiet_resets
	loop = asyncio.get_running_loop()
	before = loop.get_exception_handler()
	loop.set_exception_handler(None)
	seen = []
	loop.default_exception_handler = lambda context: seen.append(context)
	try:
		quiet_resets(loop)
		handler = loop.get_exception_handler()
		handler(loop, {"exception": ConnectionResetError(10054, "reset"),
			"handle": "<Handle _ProactorBasePipeTransport._call_connection_lost()>"})
		assert seen == []
		handler(loop, {"exception": ValueError("other"), "handle": "<Handle something()>"})
		assert len(seen) == 1
	finally:
		del loop.default_exception_handler
		loop.set_exception_handler(before)


async def test_news_up_to_a_replays_clock():
	"""(2026-12-16) A replay asks the headlines up to its clock ("news_range"): IB's historical news end there; not
	kept, so the live headlines are not mixed with them."""
	ibkr = FakeIBKR()
	day = datetime(2026, 10, 19, tzinfo=timezone.utc)
	ibkr.data.news = [NewsArticle(id=f"n{h}", headline=f"At {h}", created_at=day + timedelta(hours=h), symbols=["CRWV"],
		source="DJ-N") for h in (12, 14, 16)]
	market = ib.IBMarket(ib.IBSource(ibkr=ibkr))
	await market.start()
	assert "news_range" in market.features
	items = await market.get_news(["CRWV"], 10, day, day + timedelta(hours=14, minutes=30))
	assert sorted(i.id for i in items) == ["n12", "n14"]
	assert sorted(i.id for i in await market.get_news(["CRWV"], 10, day)) == ["n12", "n14", "n16"]
	await market.stop()
