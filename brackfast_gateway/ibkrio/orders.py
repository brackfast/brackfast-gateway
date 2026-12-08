"""Orders: alpacio's OrderRequest -> IB orders, the PLACE_ORDER message, and the
order tracker that turns IB's openOrder / orderStatus / execDetails / error
messages into alpacio-style ``Order`` s and ``TradeUpdate`` events.

Ids: an Order's ``id`` is IB's permanent id (``perm_id``, unique for the account);
``order_id`` is the placing client's own number (``client_id``). Only the placing
client can modify or cancel an order (client id 0 also orders placed in TWS).
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Callable

from .contracts import asset_class, symbol_of
from .errors import INFO_CODES, WARNING_CODES, IBKRError
from .models.base import dec
from .models.ib import (
	CommissionReport, CompletedOrder, Contract, ErrorMsg, Execution, IBOrder, OpenOrder, OrderStatusMsg,
)
from .models.stream import TradeUpdate
from .models.trading import Order, OrderClass, OrderRequest, OrderStatus, OrderType, TimeInForce, TradeEvent
from .protocol import UNSET_DOUBLE, UNSET_INTEGER, Out, parse_datetime

log = logging.getLogger("ibkrio.orders")

_TYPES_TO_IB = {
	OrderType.MARKET: "MKT", OrderType.LIMIT: "LMT", OrderType.STOP: "STP",
	OrderType.STOP_LIMIT: "STP LMT", OrderType.TRAILING_STOP: "TRAIL",
}
_TYPES_FROM_IB = {
	"MKT": "market", "LMT": "limit", "STP": "stop", "STP LMT": "stop_limit", "TRAIL": "trailing_stop",
	"TRAIL LIMIT": "trailing_stop", "MOC": "market", "LOC": "limit", "MOO": "market", "LOO": "limit",
}
_TIF_TO_IB = {
	TimeInForce.DAY: "DAY", TimeInForce.GTC: "GTC", TimeInForce.OPG: "OPG",
	TimeInForce.IOC: "IOC", TimeInForce.FOK: "FOK",
}
_FINAL_IB = frozenset({"Filled", "Cancelled", "ApiCancelled", "Inactive"})
# order errors that do not end the order
# an order's codes that leave it placed; INFO_CODES too: 2109 ("Outside Regular Trading Hours is ignored ... PlaceOrder
# is now being processed", a stop with outside RTH) was taken for a rejection while IB had placed the order
_ORDER_NOTICES = WARNING_CODES | INFO_CODES | {202, 10148, 10147, 161}
DUPLICATE_ORDER_ID = 103          # the order id was used before (nextValidId too low): nothing placed
ORDER_NOT_FOUND = 135             # a bracket leg whose parent was refused


def order_status(ib_status: str, filled: Decimal, has_parent: bool) -> str:
	"""IB order status -> Alpaca's."""
	if ib_status in ("PendingSubmit", "ApiPending"):
		return OrderStatus.PENDING_NEW
	if ib_status == "PreSubmitted":
		return OrderStatus.HELD if has_parent else OrderStatus.ACCEPTED
	if ib_status == "Submitted":
		return OrderStatus.PARTIALLY_FILLED if filled > 0 else OrderStatus.NEW
	if ib_status == "Filled":
		return OrderStatus.FILLED
	if ib_status in ("Cancelled", "ApiCancelled"):
		return OrderStatus.CANCELED
	if ib_status == "PendingCancel":
		return OrderStatus.PENDING_CANCEL
	if ib_status == "Inactive":
		return OrderStatus.REJECTED
	return ib_status.lower() or OrderStatus.PENDING_NEW


# -- requests -> IB orders -----------------------------------------------------------

def _ib_order(request: OrderRequest, side: str, account: str, ref: str) -> IBOrder:
	order_type = _TYPES_TO_IB.get(request.type)
	if order_type is None:
		raise ValueError(f"order type {request.type} not supported")
	tif = request.time_in_force
	if tif == TimeInForce.CLS:
		if request.type not in (OrderType.MARKET, OrderType.LIMIT):
			raise ValueError("time_in_force cls needs a market or limit order")
		order_type, tif_ib = ("MOC" if request.type == OrderType.MARKET else "LOC"), "DAY"
	else:
		tif_ib = _TIF_TO_IB.get(tif)
		if tif_ib is None:
			raise ValueError(f"time_in_force {tif} not supported")
	o = IBOrder(action=side, order_type=order_type, tif=tif_ib, account=account, order_ref=ref,
		outside_rth=request.extended_hours)
	if request.qty is not None:
		o.total_quantity = request.qty
	elif request.notional is not None:
		o.cash_qty = request.notional
	else:
		raise ValueError("qty or notional required")
	if request.type in (OrderType.LIMIT, OrderType.STOP_LIMIT):
		o.lmt_price = request.limit_price
	if request.type in (OrderType.STOP, OrderType.STOP_LIMIT):
		o.aux_price = request.stop_price
	if request.type == OrderType.TRAILING_STOP:
		if request.trail_price is not None:
			o.aux_price = request.trail_price
		else:
			o.trailing_percent = request.trail_percent
	return o


def build_orders(request: OrderRequest, account: str) -> list[IBOrder]:
	"""One IB order, or parent + legs for bracket / oto (parent first; the last one transmits), or the two orders
	of an oco (an OCA group, each transmits)."""
	side = "BUY" if request.side == "buy" else "SELL"
	exit_side = "SELL" if side == "BUY" else "BUY"
	ref = request.client_order_id or str(uuid.uuid4())
	cls = request.order_class or OrderClass.SIMPLE
	if cls == OrderClass.SIMPLE:
		return [_ib_order(request, side, account, ref)]
	if cls == OrderClass.MLEG:
		raise ValueError("order class mleg not supported")

	def leg_tp() -> IBOrder:
		assert request.take_profit is not None
		return IBOrder(action=exit_side, order_type="LMT", lmt_price=request.take_profit.limit_price,
			total_quantity=request.qty or Decimal(0), tif=_TIF_TO_IB.get(request.time_in_force, "GTC"),
			account=account, order_ref=f"{ref}.tp", outside_rth=request.extended_hours)

	def leg_sl() -> IBOrder:
		assert request.stop_loss is not None
		sl = request.stop_loss
		return IBOrder(action=exit_side, order_type="STP LMT" if sl.limit_price is not None else "STP",
			aux_price=sl.stop_price, lmt_price=sl.limit_price, total_quantity=request.qty or Decimal(0),
			tif=_TIF_TO_IB.get(request.time_in_force, "GTC"), account=account, order_ref=f"{ref}.sl",
			outside_rth=request.extended_hours)

	if request.qty is None:
		raise ValueError(f"{cls} orders need qty")
	if cls == OrderClass.OCO:
		# exits of an existing position: take profit + stop loss, one cancels the other
		if request.take_profit is None or request.stop_loss is None:
			raise ValueError("oco orders need take_profit and stop_loss")
		tp, sl = leg_tp(), leg_sl()
		tp.action = sl.action = side  # the request's side is the exit's side
		tp.order_ref, sl.order_ref = ref, f"{ref}.sl"
		group = f"oca-{ref}"
		for o in (tp, sl):
			o.oca_group, o.oca_type = group, 1
		# both transmit: an OCA group has no parent whose last child sends the rest (transmit=False would keep
		# the take profit unsent at the gateway, and the stop loss alone would work)
		return [tp, sl]
	parent = _ib_order(request, side, account, ref)
	legs = []
	if request.take_profit is not None:
		legs.append(leg_tp())
	if request.stop_loss is not None:
		legs.append(leg_sl())
	if cls == OrderClass.BRACKET and len(legs) != 2:
		raise ValueError("bracket orders need take_profit and stop_loss")
	if cls == OrderClass.OTO and len(legs) != 1:
		raise ValueError("oto orders need take_profit or stop_loss")
	parent.transmit = False
	for leg in legs[:-1]:
		leg.transmit = False
	return [parent, *legs]


def place_order_fields(order_id: int, contract: Contract, o: IBOrder, server_version: int) -> list:
	"""PLACE_ORDER for an order without combo legs, algos, conditions or scale fields (IB defaults)."""
	U, D = UNSET_INTEGER, UNSET_DOUBLE
	fields = [
		Out.PLACE_ORDER, order_id, *contract.wire(), contract.sec_id_type, contract.sec_id,
		o.action, o.total_quantity, o.order_type, o.lmt_price, o.aux_price, o.tif, o.oca_group, o.account,
		"O", 0, o.order_ref, o.transmit, o.parent_id, False, False, 0, 0, o.outside_rth, False,
		"", 0.0, o.good_after_time, o.good_till_date, "", "", "",
	]
	if server_version < 177:
		fields.append("")  # faProfile
	fields += [
		"", 0, "", -1, o.oca_type, "", "", False, U, D, False, False, D, 0,
		D, D, D, D, D, False, D, U, "", D,
		False, U, o.trail_stop_price, o.trailing_percent, U, U, D,
		"", "", "", "",
		False, "", "", False, False,
		"", "", o.what_if, "", False, False, False,
		0,
		"", D, D, D, D, D, 0, "", "", "", o.cash_qty, "", "", "", "", False, False, False, False,
	]
	if server_version >= 158:
		fields.append(U)  # duration
	if server_version >= 160:
		fields.append(U)  # postToAts
	if server_version >= 162:
		fields.append(False)  # autoCancelParent
	if server_version >= 166:
		fields.append("")  # advancedErrorOverride
	if server_version >= 169:
		fields.append("")  # manualOrderTime
	return fields


# -- tracking ---------------------------------------------------------------------------

def _now() -> datetime:
	return datetime.now(timezone.utc)


class _Tracked:
	__slots__ = ("contract", "ib", "status", "filled", "avg_fill_price", "why_held", "created_at",
		"updated_at", "filled_at", "canceled_at", "failed_at", "reason", "event_status", "exec_ids", "acked")

	def __init__(self, contract: Contract, ib: IBOrder):
		self.contract = contract
		self.ib = ib
		self.status = "PendingSubmit"
		self.filled = Decimal(0)
		self.avg_fill_price: float = 0.0
		self.why_held = ""
		self.created_at = self.updated_at = _now()
		self.filled_at: datetime | None = None
		self.canceled_at: datetime | None = None
		self.failed_at: datetime | None = None
		self.reason: str | None = None
		self.event_status: str | None = None     # Alpaca status of the last event sent
		self.exec_ids: set[str] = set()
		self.acked = False

	@property
	def final(self) -> bool:
		return self.status in _FINAL_IB


UpdateListener = Callable[[TradeUpdate], None]


class OrderTracker:
	"""Keeps every order this connection hears about; emits TradeUpdates to its listeners."""

	def __init__(self, own_client_id: int):
		self.own_client_id = own_client_id
		self._by_perm: dict[int, _Tracked] = {}
		self._by_ref: dict[tuple[int, int], _Tracked] = {}      # (client id, order id)
		self._duplicates: set[tuple[int, int]] = set()     # (client id, order id) IB called a duplicate
		self._acks: dict[tuple[int, int], asyncio.Future] = {}
		self._listeners: list[UpdateListener] = []
		self.commissions: dict[str, CommissionReport] = {}

	def add_listener(self, listener: UpdateListener) -> None:
		self._listeners = [*self._listeners, listener]

	def remove_listener(self, listener: UpdateListener) -> None:
		self._listeners = [l for l in self._listeners if l is not listener]

	# -- lookups ------------------------------------------------------------------

	def _find(self, order_id: str) -> _Tracked | None:
		if order_id.isdigit():
			return self._by_perm.get(int(order_id))
		if "." in order_id:  # "<client id>.<order id>" before IB assigned a perm id
			client, _, oid = order_id.partition(".")
			if client.lstrip("-").isdigit() and oid.isdigit():
				return self._by_ref.get((int(client), int(oid)))
		return None

	def ib_ids(self, order_id: str) -> tuple[int, int, Contract, IBOrder] | None:
		"""(client id, order id, contract, IB order) of an Order id."""
		t = self._find(order_id)
		if t is None:
			return None
		return t.ib.client_id, t.ib.order_id, t.contract, t.ib

	def get(self, order_id: str, nested: bool = True) -> Order | None:
		t = self._find(order_id)
		return None if t is None else self._order(t, nested)

	def by_client_order_id(self, client_order_id: str) -> Order | None:
		for t in self._all():
			if t.ib.order_ref == client_order_id:
				return self._order(t, True)
		return None

	def orders(self, *, open_only: bool | None = None, nested: bool = False) -> list[Order]:
		"""Tracked orders (newest first); nested: legs inside their parents instead of on their own."""
		out = []
		for t in self._all():
			if open_only is True and t.final or open_only is False and not t.final:
				continue
			if nested and self._parent(t) is not None:
				continue
			out.append(self._order(t, nested))
		out.sort(key=lambda o: o.created_at, reverse=True)
		return out

	def _all(self) -> list[_Tracked]:
		return list({id(t): t for t in (*self._by_perm.values(), *self._by_ref.values())}.values())

	def _parent(self, t: _Tracked) -> _Tracked | None:
		if not t.ib.parent_id:
			return None
		return self._by_ref.get((t.ib.client_id, t.ib.parent_id))

	def _children(self, t: _Tracked) -> list[_Tracked]:
		if not t.ib.order_id:
			return []
		key = (t.ib.client_id, t.ib.order_id)
		return [c for c in self._all() if c.ib.parent_id and (c.ib.client_id, c.ib.parent_id) == key]

	# -- conversion -----------------------------------------------------------------

	@staticmethod
	def _id(t: _Tracked) -> str:
		return str(t.ib.perm_id) if t.ib.perm_id else f"{t.ib.client_id}.{t.ib.order_id}"

	def _order(self, t: _Tracked, nested: bool = False) -> Order:
		parent = self._parent(t)
		children = self._children(t)
		legs = [self._order(c) for c in children] if nested and children else None
		cls = OrderClass.BRACKET if (parent or len(children) > 1) else (OrderClass.OTO if children else (
			OrderClass.OCO if t.ib.oca_group and t.ib.oca_type else OrderClass.SIMPLE))
		return to_order(t.contract, t.ib, ib_status=t.status, filled=t.filled, avg_fill_price=t.avg_fill_price,
			created_at=t.created_at, updated_at=t.updated_at, filled_at=t.filled_at, canceled_at=t.canceled_at,
			failed_at=t.failed_at, why_held=t.why_held, reason=t.reason, order_class=cls,
			parent_id=self._id(parent) if parent else None, legs=legs, order_id_str=self._id(t))

	# -- acknowledgements for submit / replace ----------------------------------------------

	def expect(self, contract: Contract, ib: IBOrder) -> asyncio.Future:
		"""Track an order this client is placing; the future resolves on IB's first answer."""
		key = (ib.client_id, ib.order_id)
		t = self._by_ref.get(key)
		if t is None:
			t = _Tracked(contract, ib)
			self._by_ref[key] = t
		# a modification: the tracked order keeps its values until IB's openOrder confirms the new ones
		future = asyncio.get_running_loop().create_future()
		self._acks[key] = future
		return future

	def forget(self, client_id: int, order_id: int) -> None:
		self._acks.pop((client_id, order_id), None)

	def _ack(self, t: _Tracked, exc: BaseException | None = None) -> None:
		t.acked = True
		future = self._acks.pop((t.ib.client_id, t.ib.order_id), None)
		if future is not None and not future.done():
			if exc is not None:
				future.set_exception(exc)
			else:
				future.set_result(self._id(t))

	# -- gateway messages ------------------------------------------------------------------

	def on_message(self, msg) -> None:
		cls = type(msg)
		if cls is OpenOrder:
			self._on_open_order(msg)
		elif cls is OrderStatusMsg:
			self._on_status(msg)
		elif cls is Execution:
			self._on_execution(msg)
		elif cls is CommissionReport:
			self.commissions[msg.exec_id] = msg
		elif cls is ErrorMsg:
			self._on_error(msg)

	def _track(self, client_id: int, order_id: int, perm_id: int) -> _Tracked | None:
		t = self._by_perm.get(perm_id) if perm_id else None
		if t is None and order_id:
			t = self._by_ref.get((client_id, order_id))
		if t is not None and perm_id and not t.ib.perm_id:
			t.ib.perm_id = perm_id
		if t is not None and perm_id:
			self._by_perm[perm_id] = t
		return t

	def _on_open_order(self, msg: OpenOrder) -> None:
		ib = msg.order
		if ib.what_if:
			return
		t = self._track(ib.client_id, ib.order_id, ib.perm_id)
		modified = False
		if t is None:
			t = _Tracked(msg.contract, ib)
			if ib.perm_id:
				self._by_perm[ib.perm_id] = t
			if ib.order_id:
				self._by_ref[(ib.client_id, ib.order_id)] = t
		else:
			old = t.ib
			modified = t.acked and (old.total_quantity, old.lmt_price, old.aux_price, old.trailing_percent) != (
				ib.total_quantity, ib.lmt_price, ib.aux_price, ib.trailing_percent)
			t.ib = ib
			t.contract = msg.contract
		if msg.state.status:
			self._set_status(t, msg.state.status)
		t.updated_at = _now()
		if not t.acked or (t.ib.client_id, t.ib.order_id) in self._acks:
			self._ack(t)
		if modified:
			self._emit(TradeEvent.REPLACED, t)
		self._status_event(t)

	def _on_status(self, msg: OrderStatusMsg) -> None:
		t = self._track(msg.client_id, msg.order_id, msg.perm_id)
		if t is None:
			return  # an order we never saw (another client's); openOrder brings it
		t.filled = max(t.filled, msg.filled)
		if msg.avg_fill_price:
			t.avg_fill_price = msg.avg_fill_price
		t.why_held = msg.why_held
		self._set_status(t, msg.status)
		t.updated_at = _now()
		if not t.acked:
			self._ack(t)
		self._status_event(t)

	def _set_status(self, t: _Tracked, status: str) -> None:
		if status == t.status:
			return
		if status in ("PendingSubmit", "ApiPending") and t.status in ("PreSubmitted", "Submitted"):
			return  # a working order being modified: it stays as it was
		t.status = status
		now = _now()
		if status == "Filled":
			t.filled_at = t.filled_at or now
		elif status in ("Cancelled", "ApiCancelled"):
			t.canceled_at = t.canceled_at or now
		elif status == "Inactive":
			t.failed_at = t.failed_at or now

	def _status_event(self, t: _Tracked) -> None:
		status = order_status(t.status, t.filled, bool(t.ib.parent_id))
		if status == t.event_status:
			return
		previous, t.event_status = t.event_status, status
		event = {
			OrderStatus.NEW: TradeEvent.NEW, OrderStatus.ACCEPTED: TradeEvent.NEW, OrderStatus.HELD: TradeEvent.NEW,
			OrderStatus.CANCELED: TradeEvent.CANCELED, OrderStatus.REJECTED: TradeEvent.REJECTED,
			OrderStatus.PENDING_NEW: TradeEvent.PENDING_NEW, OrderStatus.PENDING_CANCEL: TradeEvent.PENDING_CANCEL,
		}.get(status)
		# fills come from executions (with price and qty); "new" only once per order
		if event is None or event == TradeEvent.NEW and previous in (
				OrderStatus.NEW, OrderStatus.ACCEPTED, OrderStatus.HELD, OrderStatus.PARTIALLY_FILLED):
			return
		self._emit(event, t)

	def _on_execution(self, ex: Execution) -> None:
		t = self._track(ex.client_id, ex.order_id, ex.perm_id)
		if t is None or ex.exec_id in t.exec_ids:
			return
		t.exec_ids.add(ex.exec_id)
		if ex.req_id != -1 and t.filled >= ex.cum_qty:
			return  # an old execution (reqExecutions): already counted
		t.filled = max(t.filled, ex.cum_qty)
		t.avg_fill_price = ex.avg_price or t.avg_fill_price
		t.updated_at = _now()
		full = t.filled >= t.ib.total_quantity > 0
		if full:  # the execution comes before IB's "Filled" status
			t.filled_at = t.filled_at or ex.time
			t.status = "Filled"
		event = TradeEvent.FILL if full else TradeEvent.PARTIAL_FILL
		t.event_status = OrderStatus.FILLED if full else OrderStatus.PARTIALLY_FILLED
		self._emit(event, t, timestamp=ex.time, execution_id=ex.exec_id, price=dec(ex.price), qty=ex.shares)

	def _on_error(self, err: ErrorMsg) -> None:
		if err.req_id <= 0:
			return
		t = self._by_ref.get((self.own_client_id, err.req_id))
		if t is None:
			return
		code = err.code
		if not t.acked and (code == DUPLICATE_ORDER_ID or code == ORDER_NOT_FOUND and t.ib.parent_id
				and (t.ib.client_id, t.ib.parent_id) in self._duplicates):
			# an order id IB had seen (its nextValidId was too low; after a bracket it can be), or a leg of such an
			# order: nothing placed, TradingClient.submit_order places it again with new ids. No rejection to report.
			key = (t.ib.client_id, t.ib.order_id)
			if code == DUPLICATE_ORDER_ID:
				self._duplicates.add(key)
			log.info("order %s (%s %s): %s (%d): placed again with a new id", self._id(t), t.ib.action,
				symbol_of(t.contract), err.message, code)
			self._by_ref.pop(key, None)
			self._ack(t, IBKRError(code, err.message, err.req_id, err.advanced))
			return
		if code in _ORDER_NOTICES:
			if code != 202:  # 202 = cancel confirmation
				log.warning("order %s (%s %s): %s (%d)", self._id(t), t.ib.action, symbol_of(t.contract), err.message, code)
			t.reason = t.reason if code == 202 else err.message
			return
		t.reason = err.message
		log.warning("order %s (%s %s) rejected: %s (%d)", self._id(t), t.ib.action, symbol_of(t.contract), err.message, code)
		if not t.acked:
			self._set_status(t, "Inactive")
			self._ack(t, IBKRError(code, err.message, err.req_id, err.advanced))
			self._status_event(t)
		else:
			future = self._acks.pop((t.ib.client_id, t.ib.order_id), None)  # a refused modification
			if future is not None and not future.done():
				future.set_exception(IBKRError(code, err.message, err.req_id, err.advanced))
			if not t.final and t.status in ("PendingSubmit", "ApiPending"):
				self._set_status(t, "Inactive")
				self._status_event(t)
			elif t.event_status in (OrderStatus.REJECTED, OrderStatus.CANCELED):
				# IB's reason comes after its status (a margin rejection, ParentCancel): the update again, with it
				self._emit(TradeEvent.REJECTED if t.event_status == OrderStatus.REJECTED else TradeEvent.CANCELED, t)

	def _emit(self, event: str, t: _Tracked, **kw) -> None:
		if not self._listeners:
			return
		update = TradeUpdate(event=event, order=self._order(t, True), timestamp=kw.pop("timestamp", None) or _now(), **kw)
		for listener in self._listeners:
			try:
				listener(update)
			except Exception:
				log.exception("trade update listener %r failed", listener)


def to_order(contract: Contract, ib: IBOrder, *, ib_status: str, filled: Decimal, avg_fill_price: float,
		created_at: datetime, updated_at: datetime | None = None, filled_at: datetime | None = None,
		canceled_at: datetime | None = None, failed_at: datetime | None = None, why_held: str = "",
		reason: str | None = None, order_class: str = OrderClass.SIMPLE, parent_id: str | None = None,
		legs: list[Order] | None = None, order_id_str: str | None = None) -> Order:
	t = ib.order_type
	tif = "cls" if t in ("MOC", "LOC") else ("opg" if t in ("MOO", "LOO") else ib.tif.lower())
	limit = ib.lmt_price if t in ("LMT", "STP LMT", "LOC", "LOO", "TRAIL LIMIT") else None
	stop = ib.aux_price if t in ("STP", "STP LMT") else (ib.trail_stop_price if t.startswith("TRAIL") else None)
	trail_price = ib.aux_price if t.startswith("TRAIL") and ib.trailing_percent is None else None
	return Order(
		id=order_id_str or (str(ib.perm_id) if ib.perm_id else f"{ib.client_id}.{ib.order_id}"),
		client_order_id=ib.order_ref,
		symbol=symbol_of(contract),
		status=order_status(ib_status, filled, bool(ib.parent_id or ib.parent_perm_id)),
		side="buy" if ib.action == "BUY" else "sell",
		type=_TYPES_FROM_IB.get(t, t.lower()),
		time_in_force=tif,
		created_at=created_at,
		updated_at=updated_at,
		submitted_at=created_at,
		filled_at=filled_at,
		canceled_at=canceled_at,
		failed_at=failed_at,
		asset_id=str(contract.con_id) if contract.con_id else None,
		asset_class=asset_class(contract),
		order_class=order_class,
		qty=ib.total_quantity if ib.total_quantity else None,
		notional=ib.cash_qty if not ib.total_quantity else None,
		filled_qty=filled,
		filled_avg_price=dec(avg_fill_price) if filled > 0 and avg_fill_price else None,
		limit_price=limit,
		stop_price=stop,
		trail_price=trail_price,
		trail_percent=ib.trailing_percent,
		extended_hours=ib.outside_rth,
		legs=legs,
		perm_id=ib.perm_id,
		order_id=ib.order_id,
		client_id=ib.client_id,
		parent_id=parent_id,
		account=ib.account or None,
		ib_status=ib_status,
		why_held=why_held or None,
		reason=reason,
	)


def completed_to_order(msg: CompletedOrder) -> Order:
	"""A completed order (reqCompletedOrders) -> Order; legs refer to their parent by perm id."""
	ib = msg.order
	done = None
	if msg.state.completed_time:
		try:
			done = parse_datetime(msg.state.completed_time)
		except ValueError:
			done = None
	when = done if isinstance(done, datetime) else _now()
	status = msg.state.status
	filled = ib.filled_quantity or Decimal(0)
	return to_order(msg.contract, ib, ib_status=status, filled=filled, avg_fill_price=0.0, created_at=when,
		updated_at=when, filled_at=when if status == "Filled" else None,
		canceled_at=when if status in ("Cancelled", "ApiCancelled") else None,
		reason=msg.state.completed_status or None,
		parent_id=str(ib.parent_perm_id) if ib.parent_perm_id else None,
		order_class=OrderClass.BRACKET if ib.parent_perm_id else OrderClass.SIMPLE)
