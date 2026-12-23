"""An in-memory stand-in for ibkrio's IBKR, for the IB tests: orders as IB keeps them (a bracket's legs held with
their parent's id, an OCO's two orders in one group, cancels one by one), reported through the trade update
listener; quotes / bars, history, snapshots, news and the symbol search answer from what the test puts in."""
from __future__ import annotations

import asyncio
import itertools
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

from brackfast_gateway.ibkrio.models import Account, Order as IBOrder, TradeUpdate

T0 = datetime(2026, 10, 28, 14, 0, tzinfo=timezone.utc)
_ids = itertools.count(900)


def ib_order(id, ref, type="limit", status="new", parent=None, client_id=31, **kw) -> IBOrder:
	return IBOrder(id=id, client_order_id=ref, symbol=kw.pop("symbol", "SPY"), status=status, side=kw.pop("side", "buy"),
		type=type, time_in_force=kw.pop("time_in_force", "gtc"), created_at=T0, qty=kw.pop("qty", Decimal(1)),
		parent_id=parent, client_id=client_id, **kw)


class FakeOrders:
	def __init__(self) -> None:
		self.listeners: list = []
		self.is_ready = False
		self.ready_handlers: list = []
		self.lost_handlers: list = []

	def on_trade_update(self, listener) -> None:
		self.listeners.append(listener)

	def on_ready(self, listener) -> None:
		self.ready_handlers.append(listener)

	def on_disconnected(self, listener) -> None:
		self.lost_handlers.append(listener)

	def lose(self) -> None:
		"""IB Gateway closed: as ibkrio's stream, not ready, then its StreamDisconnected."""
		self.is_ready = False
		for handler in self.lost_handlers:
			handler(None)

	def regain(self) -> None:
		self.is_ready = True
		for handler in self.ready_handlers:
			handler(None)

	async def start(self) -> None:
		self.is_ready = True

	def report(self, event: str, order: IBOrder, **kw) -> None:
		for listener in self.listeners:
			listener(TradeUpdate(event=event, order=order, timestamp=T0, **kw))


class FakeTrading:
	def __init__(self, ib: "FakeIBKR") -> None:
		self.ib = ib
		self.orders: dict[str, IBOrder] = {}
		self.positions: list = []
		self.calls: list[str] = []
		self.reject: str | None = None

	def daily_pnl(self):
		return None

	async def wait_daily_pnl(self, timeout: float):
		return None

	async def get_account(self) -> Account:
		return Account(id="DU123456", account_number="DU123456", status="ACTIVE", equity=Decimal(1000),
			last_equity=Decimal(990), cash=Decimal(1000), buying_power=Decimal(4000))

	async def get_positions(self) -> list:
		return list(self.positions)

	async def get_orders(self, params) -> list[IBOrder]:
		return [o for o in self.orders.values() if o.is_open and not o.parent_id]

	async def get_asset(self, symbol: str):
		return SimpleNamespace(name=f"{symbol.upper()} Inc")

	def _new(self, ref: str, **kw) -> IBOrder:
		o = ib_order(str(next(_ids)), ref, client_id=self.ib.client.client_id, **kw)
		self.orders[o.id] = o
		return o

	async def submit_order(self, req) -> IBOrder:
		self.calls.append(f"submit {req.client_order_id}")
		if self.reject:
			raise RuntimeError(self.reject)
		common = dict(symbol=req.symbol, time_in_force=str(req.time_in_force), qty=req.qty)
		if req.order_class == "bracket":
			exit_side = "sell" if req.side == "buy" else "buy"
			top = self._new(req.client_order_id, type=str(req.type), side=str(req.side), limit_price=req.limit_price,
				stop_price=req.stop_price, **common)
			tp = self._new(f"{req.client_order_id}.tp", type="limit", side=exit_side, status="held", parent=top.id,
				limit_price=req.take_profit.limit_price, **common)
			sl = self._new(f"{req.client_order_id}.sl", type="stop", side=exit_side, status="held", parent=top.id,
				stop_price=req.stop_loss.stop_price, **common)
			return _with_legs(top, [tp, sl])
		if req.order_class == "oco":
			tp = self._new(req.client_order_id, type="limit", side=str(req.side), order_class="oco",
				limit_price=req.take_profit.limit_price, **common)
			sl = self._new(f"{req.client_order_id}.sl", type="stop", side=str(req.side), order_class="oco",
				stop_price=req.stop_loss.stop_price, **common)
			return _with_legs(tp, [sl])
		return self._new(req.client_order_id, type=str(req.type), side=str(req.side), limit_price=req.limit_price,
			stop_price=req.stop_price, **common)

	def set(self, ib_id: str, **kw) -> IBOrder:
		import msgspec
		o = self.orders[ib_id] = msgspec.structs.replace(self.orders[ib_id], **kw)
		return o

	async def cancel_order(self, ib_id: str) -> None:
		self.calls.append(f"cancel {ib_id}")
		self.ib.orders.report("canceled", self.set(ib_id, status="canceled"))

	async def replace_order(self, ib_id: str, req) -> None:
		self.calls.append(f"replace {ib_id}")
		kw = {k: v for k in ("qty", "limit_price", "stop_price") if (v := getattr(req, k)) is not None}
		self.ib.orders.report("replaced", self.set(ib_id, **kw))

	async def cancel_all_orders(self) -> None:
		self.calls.append("cancel all")
		for o in list(self.orders.values()):
			if o.is_open:
				self.ib.orders.report("canceled", self.set(o.id, status="canceled"))

	async def close_position(self, symbol: str) -> IBOrder:
		self.calls.append(f"close {symbol}")
		return self._new("", type="market", side="sell", symbol=symbol)


def _with_legs(top: IBOrder, legs: list[IBOrder]) -> IBOrder:
	import msgspec
	return msgspec.structs.replace(top, legs=legs)


class FakeStocks:
	def __init__(self) -> None:
		self.handlers: dict = {}
		self.subscribed: set[tuple[str, str]] = set()
		self.is_ready = False

	def on(self, kind, handler) -> None:
		self.handlers.setdefault(kind, []).append(handler)

	async def start(self) -> None:
		self.is_ready = True

	def subscribe(self, kind: str, symbol: str) -> None:
		self.subscribed.add((kind, symbol))

	def unsubscribe(self, kind: str, symbol: str) -> None:
		self.subscribed.discard((kind, symbol))

	def emit(self, msg) -> None:
		for handler in self.handlers.get(type(msg), ()):
			handler(msg)


class FakeData:
	def __init__(self) -> None:
		self.news: list = []
		self.news_calls: list = []               # (symbols, limit, start) of each get_news
		self.news_fails = False                  # get_news raises (IB gave no answer)
		self.bars: dict[str, list] = {}
		self.snapshots: dict = {}                # symbol -> ibkrio Snapshot (missing: IB does not know it)
		self.snapshot_calls: list[str] = []

	async def open_day_line(self, symbol, **_kw):
		self.snapshot_calls.append(symbol)
		await asyncio.sleep(0)
		return FakeLine(self, symbol)

	async def get_news_providers(self, timeout: float = 5.0, fresh: bool = False):
		return ["BRFG"] if self.news else []

	async def get_news(self, symbols, limit=50, start=None, end=None):
		self.news_calls.append((list(symbols), limit, start) + ((end,) if end is not None else ()))
		if self.news_fails:
			raise TimeoutError("no answer to request 1 within 10 s")
		return [n for n in self.news if (start is None or n.created_at >= start)
			and (end is None or n.created_at <= end)][:limit]

	async def get_stock_bars(self, params, **_kw):
		rows = [b for b in self.bars.get(params.symbols[0], ()) if params.start <= b.timestamp <= params.end]
		return {params.symbols[0]: rows[-params.limit:]}


class FakeLine:
	"""An ibkrio DayLine: its snapshot is the test's (FakeData.snapshots) at each call, as IB streams on."""

	def __init__(self, data: FakeData, symbol: str, error=None) -> None:
		self.data, self.symbol, self.error = data, symbol, error
		self.ready, self.closed = True, False

	async def wait(self, timeout: float) -> bool:
		return True

	def close(self) -> None:
		self.closed = True

	def snapshot(self):
		return self.data.snapshots.get(self.symbol)


class FakeIBKR:
	def __init__(self, account: str = "DU123456", client_id: int = 31) -> None:
		self.account = account
		self.client = SimpleNamespace(client_id=client_id, add_listener=lambda listener: None)
		self.orders = FakeOrders()
		self.trading = FakeTrading(self)
		self.stocks = FakeStocks()
		self.data = FakeData()
		self.samples: list = []
		self.contracts = SimpleNamespace(search=self._search)
		self.opened = 0
		self.scans: dict[str, list] = {}           # scan code -> its ScanRows (an unknown code: IB's error 162)
		self.scanned: list[tuple] = []            # (code, filters, rows) asked
		self.scanner = SimpleNamespace(scan=self._scan)

	async def _scan(self, code: str, filters=None, *, rows: int = 50, **kw):
		from brackfast_gateway.ibkrio.errors import IBKRError
		await asyncio.sleep(0)
		self.scanned.append((code, dict(filters or {}), rows))
		if code not in self.scans:
			raise IBKRError(162, "Historical Market Data Service error message:Scanner type with code ... is invalid", 1)
		return list(self.scans[code])[:rows]

	async def _search(self, pattern: str):
		await asyncio.sleep(0)
		return list(self.samples)

	async def open(self) -> None:
		self.opened += 1

	async def close(self) -> None:
		self.opened = 0
