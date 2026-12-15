"""Trading: alpacio's TradingClient methods on the gateway connection.

Same names, arguments and return types as ``alpacio.TradingClient`` where IB has
an equivalent: get_account, get_positions / get_position, get_orders / get_order /
get_order_by_client_id, submit_order, replace_order, cancel_order /
cancel_all_orders, close_position / close_all_positions, get_asset, get_clock,
get_calendar.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timezone
from decimal import Decimal

from .connection import IBClient
from .contracts import Contracts, asset_class, symbol_of
from .errors import IBKRError
from .models.base import dec
from .models.ib import (
	AccountDownloadEnd, AccountSummaryEnd, AccountSummaryValue, CompletedOrder, CompletedOrdersEnd,
	ContractDetails, Execution, ExecutionEnd, IBOrder, OpenOrder, OpenOrderEnd, PnL, PortfolioValue, PositionEnd, PositionMsg,
)
from .models.trading import (
	Account, Asset, CalendarDay, Clock, GetOrdersParams, MultiStatusResult, Order, OrderRequest, OrderType,
	Position, QueryOrderStatus, ReplaceOrderRequest,
)
from .orders import (
	DUPLICATE_ORDER_ID, ORDER_NOT_FOUND, OrderTracker, build_orders, completed_to_order, place_order_fields,
)
from .protocol import ET, Out, _zone

# account summary tags (reqAccountSummary)
SUMMARY_TAGS = (
	"AccountType,NetLiquidation,TotalCashValue,SettledCash,AccruedCash,BuyingPower,EquityWithLoanValue,"
	"PreviousDayEquityWithLoanValue,GrossPositionValue,RegTEquity,RegTMargin,SMA,InitMarginReq,MaintMarginReq,"
	"AvailableFunds,ExcessLiquidity,Cushion,FullInitMarginReq,FullMaintMarginReq,FullAvailableFunds,"
	"FullExcessLiquidity,LookAheadNextChange,LookAheadInitMarginReq,LookAheadMaintMarginReq,"
	"LookAheadAvailableFunds,LookAheadExcessLiquidity,HighestSeverity,DayTradesRemaining,Leverage"
)
DUPLICATE_TRIES = 4               # an order placed again with new ids at most this often after IB's 103 (duplicate id)
DUPLICATE_SKIP = 10               # ids skipped before it is placed again
CALENDAR_SYMBOL = "SPY"           # its trading / liquid hours give the clock and the calendar
PNL_SETTLE = 2.0                  # s: reqPnL's first answer, when 0.0, counts only alone this long (IB paper: 0.0,
                                  #   the real value a second later)


class TradingClient:
	log_name = "trading"              # logger ibkrio.trading (as the IBKR attribute)

	def __init__(self, client: IBClient, contracts: Contracts, tracker: OrderTracker):
		self._client = client
		self._contracts = contracts
		self._tracker = tracker
		self._log = logging.getLogger(f"ibkrio.{self.log_name}")
		self._portfolio: dict[int, PortfolioValue] = {}      # con id -> latest portfolio value
		self._portfolio_ready: asyncio.Future | None = None
		self._pnl_req: int | None = None                    # reqPnL's subscription (None: not asked on this connection)
		self._pnl: PnL | None = None
		self._pnl_count = 0
		self._pnl_first = 0.0                                # (loop time) its first answer
		client.add_listener(self._on_message)

	def _on_message(self, msg) -> None:
		cls = type(msg)
		if cls is PortfolioValue:
			if msg.account == self._client.account:
				self._portfolio[msg.contract.con_id] = msg
		elif cls is AccountDownloadEnd:
			if self._portfolio_ready is not None and not self._portfolio_ready.done():
				self._portfolio_ready.set_result(None)
		elif cls.__name__ == "StreamDisconnected":
			self._portfolio_ready = None
			self._portfolio.clear()
			if self._pnl_req is not None:
				self._client.unsubscribe(self._pnl_req)
			self._pnl_req, self._pnl, self._pnl_count = None, None, 0

	@property
	def account_id(self) -> str:
		return self._client.account

	# -- account ---------------------------------------------------------------

	def daily_pnl(self) -> float | None:
		"""Today's profit / loss of the account (reqPnL, subscribed on the first call per connection): None until IB's
		answer settled. A first answer of 0.0 alone counts only after PNL_SETTLE (IB paper sent 0.0 first once, the
		real value a second later); any other at once (IB answers in 0.6 s and again only when it changes)."""
		client = self._client
		if self._pnl_req is None and client.is_ready and client.account:
			self._pnl_req = req = client.next_req_id()
			client.subscribe(req, self._on_pnl)
			client.send(Out.REQ_PNL, req, client.account, "")
		p = self._pnl
		if p is None or (self._pnl_count < 2 and not p.daily
				and asyncio.get_running_loop().time() - self._pnl_first < PNL_SETTLE):
			return None
		return p.daily

	async def wait_daily_pnl(self, timeout: float = 5.0) -> float | None:
		"""daily_pnl once settled (subscribing first if needed), None when not within ``timeout`` seconds."""
		loop = asyncio.get_running_loop()
		until = loop.time() + timeout
		while (daily := self.daily_pnl()) is None and loop.time() < until:
			await asyncio.sleep(0.1)
		return daily

	def _on_pnl(self, msg) -> None:
		if type(msg) is not PnL:
			return
		if self._pnl_count == 0:
			self._pnl_first = asyncio.get_running_loop().time()
		self._pnl, self._pnl_count = msg, self._pnl_count + 1

	async def get_account(self) -> Account:
		"""``last_equity``: IB's PreviousDayEquityWithLoanValue where it sends one (IB paper sends none, neither in the
		summary nor in the account updates, 2026-12-02), else equity - today's P&L (daily_pnl), else None."""
		client = self._client

		req: list[int] = []

		def send(req_id: int) -> None:
			req.append(req_id)  # a summary is a subscription: cancel it after the first round
			client.send(Out.REQ_ACCOUNT_SUMMARY, 1, req_id, "All", SUMMARY_TAGS)

		try:
			items = await client.collect(send, AccountSummaryValue, AccountSummaryEnd)
		finally:
			if req and client.is_ready:
				client.send(Out.CANCEL_ACCOUNT_SUMMARY, 1, req[0])
		account = client.account
		values = {i.tag: i.value for i in items if i.account == account}
		currency = next((i.currency for i in items if i.account == account and i.tag == "NetLiquidation"), "USD")

		def d(tag: str) -> Decimal | None:
			v = values.get(tag)
			try:
				return Decimal(v) if v not in (None, "") else None
			except ArithmeticError:
				return None

		equity, last_equity = d("NetLiquidation"), d("PreviousDayEquityWithLoanValue")
		daily = self.daily_pnl()
		if last_equity is None and equity is not None and daily is not None:
			last_equity = equity - Decimal(str(daily))
		return Account(
			id=account, account_number=account, status="ACTIVE", currency=currency or "USD",
			cash=d("TotalCashValue"), equity=equity, last_equity=last_equity,
			portfolio_value=d("NetLiquidation"), buying_power=d("BuyingPower"), regt_buying_power=d("BuyingPower"),
			daytrading_buying_power=d("BuyingPower"), non_marginable_buying_power=d("AvailableFunds"),
			long_market_value=None, short_market_value=None, initial_margin=d("InitMarginReq"),
			maintenance_margin=d("MaintMarginReq"), sma=d("SMA"), multiplier=d("Leverage"),
			shorting_enabled=values.get("AccountType", "").upper() != "CASH",
			values=values,
		)

	# -- positions --------------------------------------------------------------

	async def _ensure_portfolio(self) -> None:
		"""Subscribe to account updates once (market prices / values / P&L of the positions)."""
		client = self._client
		await client.connect()
		if self._portfolio_ready is None:
			self._portfolio_ready = asyncio.get_running_loop().create_future()
			client.send(Out.REQ_ACCT_DATA, 2, True, client.account)
		try:
			await asyncio.wait_for(asyncio.shield(self._portfolio_ready), client.timeout)
		except asyncio.TimeoutError:
			self._log.warning("no portfolio from the gateway within %g s; positions without market values", client.timeout)

	async def get_positions(self) -> list[Position]:
		client = self._client
		await self._ensure_portfolio()
		items = await client.collect_global((Out.REQ_POSITIONS, 1), PositionMsg, PositionEnd)
		client.send(Out.CANCEL_POSITIONS, 1)
		return [self._position(p) for p in items if p.account == client.account and p.position != 0]

	async def get_position(self, symbol_or_id: str) -> Position:
		for p in await self.get_positions():
			if p.symbol == symbol_or_id or p.asset_id == symbol_or_id:
				return p
		raise IBKRError(404, f"position does not exist: {symbol_or_id}")

	def _position(self, p: PositionMsg) -> Position:
		c = p.contract
		mult = Decimal(c.multiplier) if c.multiplier not in ("", "0") else Decimal(1)
		qty = p.position
		avg = dec(p.avg_cost) / mult if p.avg_cost else None
		pv = self._portfolio.get(c.con_id)
		price = dec(pv.market_price) if pv else None
		value = dec(pv.market_value) if pv else None
		cost = avg * qty * mult if avg is not None else None
		unrealized = dec(pv.unrealized_pnl) if pv and pv.unrealized_pnl is not None else None
		return Position(
			asset_id=str(c.con_id), symbol=symbol_of(c), side="long" if qty > 0 else "short", qty=qty,
			exchange=c.primary_exchange or c.exchange or None, asset_class=asset_class(c),
			avg_entry_price=avg, qty_available=qty, market_value=value, cost_basis=cost,
			unrealized_pl=unrealized,
			unrealized_plpc=(unrealized / abs(cost)) if unrealized is not None and cost else None,
			current_price=price, con_id=c.con_id, account=p.account,
			realized_pl=dec(pv.realized_pnl) if pv and pv.realized_pnl is not None else None,
		)

	async def close_position(self, symbol_or_id: str, *, qty: Decimal | float | str | None = None,
			percentage: Decimal | float | str | None = None) -> Order:
		"""Market order against the position (all of it, ``qty`` shares or ``percentage`` %)."""
		position = await self.get_position(symbol_or_id)
		size = abs(position.qty)
		if qty is not None:
			size = min(size, dec(qty))
		elif percentage is not None:
			size = (size * dec(percentage) / 100).quantize(Decimal(1))
		if size <= 0:
			raise ValueError("nothing to close")
		side = "sell" if position.qty > 0 else "buy"
		return await self.submit_order(OrderRequest.market(position.symbol, side, size))

	async def close_all_positions(self, *, cancel_orders: bool = False) -> list[MultiStatusResult]:
		if cancel_orders:
			await self.cancel_all_orders()
		out = []
		for p in await self.get_positions():
			try:
				order = await self.close_position(p.symbol)
				out.append(MultiStatusResult(status=200, symbol=p.symbol, body={"id": order.id}))
			except (IBKRError, ValueError) as exc:
				out.append(MultiStatusResult(status=400, symbol=p.symbol, body={"message": str(exc)}))
		return out

	# -- orders -------------------------------------------------------------------

	async def _refresh_open_orders(self) -> None:
		client = self._client
		await client.collect_global((Out.REQ_ALL_OPEN_ORDERS, 1), OpenOrder, OpenOrderEnd)

	async def _completed_orders(self) -> list[Order]:
		client = self._client
		items = await client.collect_global((Out.REQ_COMPLETED_ORDERS, False), CompletedOrder, CompletedOrdersEnd)
		return [completed_to_order(i) for i in items if i.order.account in ("", client.account)]

	async def get_executions(self) -> list[Execution]:
		"""The account's executions IB keeps (the current day's, of every client and TWS), oldest first
		(reqExecutions with an empty filter)."""
		client = self._client

		def send(req_id: int) -> None:
			client.send(Out.REQ_EXECUTIONS, 3, req_id, 0, "", "", "", "", "", "")
		items = await client.collect(send, Execution, ExecutionEnd)
		account = client.account
		return sorted((i for i in items if i.account in ("", account)), key=lambda e: e.time)

	async def get_orders(self, params: GetOrdersParams | None = None) -> list[Order]:
		"""Open orders (default), closed ones (``status=closed``: this session's and IB's completed orders) or all.

		IB keeps completed orders of the current day (and of open GTC orders); ``limit``, ``symbols``,
		``side``, ``after`` / ``until`` and ``direction`` filter as with Alpaca.
		"""
		params = params or GetOrdersParams()
		status = params.status or QueryOrderStatus.OPEN
		await self._refresh_open_orders()
		nested = bool(params.nested)
		orders: list[Order] = []
		if status in (QueryOrderStatus.OPEN, QueryOrderStatus.ALL):
			orders += self._tracker.orders(open_only=True, nested=nested)
		if status in (QueryOrderStatus.CLOSED, QueryOrderStatus.ALL):
			tracked = self._tracker.orders(open_only=False, nested=nested)
			known = {o.id for o in tracked} | {leg.id for o in tracked for leg in o.legs or ()}
			completed = [o for o in await self._completed_orders() if o.id not in known]
			if nested:
				completed = _nest(completed)
			orders += tracked + completed
		account = self._client.account
		orders = [o for o in orders if o.account in (None, account)]
		if params.symbols:
			wanted = set(params.symbols)
			orders = [o for o in orders if o.symbol in wanted]
		if params.side:
			orders = [o for o in orders if o.side == params.side]
		if params.after:
			orders = [o for o in orders if o.created_at > params.after]
		if params.until:
			orders = [o for o in orders if o.created_at < params.until]
		orders.sort(key=lambda o: o.created_at, reverse=params.direction != "asc")
		limit = params.limit or 50
		return orders[:limit]

	async def get_order(self, order_id: str, *, nested: bool = False) -> Order:
		order = self._tracker.get(order_id, nested)
		if order is None:
			await self._refresh_open_orders()
			order = self._tracker.get(order_id, nested)
		if order is None:
			for o in await self._completed_orders():
				if o.id == order_id:
					return o
			raise IBKRError(404, f"order not found: {order_id}")
		return order

	async def get_order_by_client_id(self, client_order_id: str) -> Order:
		order = self._tracker.by_client_order_id(client_order_id)
		if order is None:
			await self._refresh_open_orders()
			order = self._tracker.by_client_order_id(client_order_id)
		if order is None:
			for o in await self._completed_orders():
				if o.client_order_id == client_order_id:
					return o
			raise IBKRError(404, f"order not found: {client_order_id}")
		return order

	async def submit_order(self, order: OrderRequest) -> Order:
		"""Place an order (bracket / oto / oco as parent + legs) and wait for the gateway to take it. IB refusing an
		order id as a duplicate (its nextValidId can be too low, e.g. after a bracket of an earlier connection of this
		client id the same day) places the whole order again with ids further up, when none of it was taken."""
		client = self._client
		await client.connect()
		contract = await self._contracts.contract(order.symbol)
		for attempt in range(DUPLICATE_TRIES):
			ib_orders = build_orders(order, client.account)
			for o in ib_orders:
				o.client_id = client.client_id
				o.order_id = client.next_order_id()
			parent = ib_orders[0]
			for o in ib_orders[1:]:
				if not o.oca_group:
					o.parent_id = parent.order_id
			acks = [self._tracker.expect(contract, o) for o in ib_orders]
			for o in ib_orders:
				client.send(*place_order_fields(o.order_id, contract, o, client.server_version))
			try:
				answers = await asyncio.wait_for(asyncio.gather(*acks, return_exceptions=True), client.timeout)
			except asyncio.TimeoutError:
				raise TimeoutError(f"no answer from the gateway for order {parent.order_ref} within {client.timeout:g} s") from None
			finally:
				for o in ib_orders:
					self._tracker.forget(o.client_id, o.order_id)
			errors = [a for a in answers if isinstance(a, BaseException)]
			duplicate = errors and len(errors) == len(answers) and all(isinstance(e, IBKRError)
				and e.code in (DUPLICATE_ORDER_ID, ORDER_NOT_FOUND) for e in errors)
			if duplicate and attempt + 1 < DUPLICATE_TRIES:
				self._log.warning("order %s: IB called order id %d a duplicate; placing it again with new ids",
					parent.order_ref, parent.order_id)
				client.skip_order_ids(DUPLICATE_SKIP)
				continue
			if errors:
				raise next((e for e in errors if not (isinstance(e, IBKRError) and e.code == ORDER_NOT_FOUND)), errors[0])
			break
		ids = answers
		result = self._tracker.get(ids[0], nested=True)
		assert result is not None
		if result.order_class == "oco" and len(ids) > 1:
			result.legs = [o for o in (self._tracker.get(i) for i in ids[1:]) if o is not None]
		return result

	async def replace_order(self, order_id: str, changes: ReplaceOrderRequest) -> Order:
		"""Modify an order of this client in place (IB keeps the id; Alpaca would create a new order)."""
		client = self._client
		found = self._tracker.ib_ids(order_id)
		if found is None:
			await self._refresh_open_orders()
			found = self._tracker.ib_ids(order_id)
		if found is None:
			raise IBKRError(404, f"order not found: {order_id}")
		client_id, ib_order_id, contract, ib = found
		if client_id != client.client_id:
			raise IBKRError(10147, f"order {order_id} belongs to client {client_id}; only it can modify it")
		new = IBOrder(**{f: getattr(ib, f) for f in ib.__struct_fields__})
		if changes.qty is not None:
			new.total_quantity = changes.qty
		if changes.limit_price is not None:
			new.lmt_price = changes.limit_price
		if changes.stop_price is not None:
			new.aux_price = changes.stop_price
		if changes.trail is not None:
			if new.trailing_percent is not None:
				new.trailing_percent = changes.trail
			else:
				new.aux_price = changes.trail
		if changes.time_in_force is not None:
			new.tif = str(changes.time_in_force).upper()
		if changes.client_order_id is not None:
			new.order_ref = changes.client_order_id
		new.transmit = True
		contract = await self._contracts.contract(symbol_of(contract))
		ack = self._tracker.expect(contract, new)
		client.send(*place_order_fields(ib_order_id, contract, new, client.server_version))
		try:
			await asyncio.wait_for(ack, client.timeout)
		except asyncio.TimeoutError:
			raise TimeoutError(f"no answer from the gateway for the change of {order_id}") from None
		finally:
			self._tracker.forget(client_id, ib_order_id)
		result = self._tracker.get(order_id, nested=True)
		assert result is not None
		return result

	async def cancel_order(self, order_id: str) -> None:
		"""Request the cancel (the confirmation arrives as a "canceled" trade update)."""
		client = self._client
		await client.connect()
		found = self._tracker.ib_ids(order_id)
		if found is None:
			await self._refresh_open_orders()
			found = self._tracker.ib_ids(order_id)
		if found is None:
			raise IBKRError(404, f"order not found: {order_id}")
		client_id, ib_order_id, _, _ = found
		if client_id != client.client_id and client.client_id != 0:
			raise IBKRError(10147, f"order {order_id} belongs to client {client_id}; only it can cancel it")
		fields = [Out.CANCEL_ORDER, 1, ib_order_id]
		if client.server_version >= 169:
			fields.append("")  # manualOrderCancelTime
		client.send(*fields)

	async def cancel_all_orders(self) -> list[MultiStatusResult]:
		"""IB's global cancel: every open order of the account, from all clients and TWS."""
		client = self._client
		await self._refresh_open_orders()
		open_orders = self._tracker.orders(open_only=True)
		client.send(Out.REQ_GLOBAL_CANCEL, 1)
		return [MultiStatusResult(status=200, id=o.id) for o in open_orders]

	# -- assets ---------------------------------------------------------------------

	async def get_asset(self, symbol_or_id: str) -> Asset:
		details = await self._contracts.resolve(symbol_or_id)
		return _asset(details)

	# -- clock / calendar ------------------------------------------------------------

	async def get_clock(self) -> Clock:
		"""Regular session state from SPY's liquid hours."""
		details = await self._contracts.resolve(CALENDAR_SYMBOL)
		sessions = _sessions(details.liquid_hours, details.time_zone_id)
		now = datetime.now(timezone.utc)
		is_open = any(s <= now < e for s, e in sessions)
		next_open = next((s for s, _ in sessions if s > now), None)
		next_close = next((e for s, e in sessions if e > now), None)
		if next_open is None or next_close is None:
			raise IBKRError(0, "no upcoming session in the gateway's trading hours")
		return Clock(timestamp=now, is_open=is_open, next_open=next_open, next_close=next_close)

	async def get_calendar(self, start: date | None = None, end: date | None = None) -> list[CalendarDay]:
		"""Trading days with regular and extended hours (New York times as "HH:MM").

		IB's contract details only list the days around today (about a week), so
		``start`` / ``end`` outside that range return nothing.
		"""
		details = await self._contracts.resolve(CALENDAR_SYMBOL)
		regular = _sessions(details.liquid_hours, details.time_zone_id)
		extended = _sessions(details.trading_hours, details.time_zone_id)
		days: dict[date, CalendarDay] = {}
		for s, e in regular:
			day = s.astimezone(ET).date()
			days[day] = CalendarDay(date=day, open=f"{s.astimezone(ET):%H:%M}", close=f"{e.astimezone(ET):%H:%M}")
		for s, e in extended:
			day = s.astimezone(ET).date()
			if day in days:
				days[day].session_open = f"{s.astimezone(ET):%H%M}"
				days[day].session_close = f"{e.astimezone(ET):%H%M}"
		return [d for k, d in sorted(days.items()) if (start is None or k >= start) and (end is None or k <= end)]


def _nest(orders: list[Order]) -> list[Order]:
	by_id = {o.id: o for o in orders}
	out = []
	for o in orders:
		parent = by_id.get(o.parent_id) if o.parent_id else None
		if parent is not None:
			parent.legs = [*(parent.legs or ()), o]
		else:
			out.append(o)
	return out


def _asset(d: ContractDetails) -> Asset:
	c = d.contract
	return Asset(
		id=str(c.con_id), symbol=symbol_of(c), asset_class=asset_class(c), exchange=c.primary_exchange or c.exchange,
		name=d.long_name, status="active", tradable=True, marginable=True, shortable=True,
		fractionable=bool(d.size_increment is not None and d.size_increment < 1),
		min_order_size=d.min_size, min_trade_increment=d.size_increment,
		price_increment=dec(d.min_tick) if d.min_tick else None,
		con_id=c.con_id, primary_exchange=c.primary_exchange or None, currency=c.currency or None,
		time_zone=d.time_zone_id or None, industry=d.industry or None, category=d.category or None,
		stock_type=d.stock_type or None,
	)


def _sessions(hours: str, tz_name: str) -> list[tuple[datetime, datetime]]:
	"""IB hours "20261022:0930-20261022:1600;20261024:CLOSED" -> [(start, end)] in UTC."""
	tz = _zone(tz_name) or ET
	out = []
	for part in hours.split(";"):
		if not part or "CLOSED" in part or "-" not in part:
			continue
		a, b = part.split("-", 1)
		out.append((_hours_point(a, tz), _hours_point(b, tz)))
	return sorted(out)


def _hours_point(text: str, tz) -> datetime:
	day, hhmm = text.split(":")
	naive = datetime(int(day[:4]), int(day[4:6]), int(day[6:8]), int(hhmm[:2]), int(hhmm[2:4]))
	return naive.replace(tzinfo=tz).astimezone(timezone.utc)
