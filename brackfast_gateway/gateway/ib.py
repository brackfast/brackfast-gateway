"""Interactive Brokers as the gateway's broker and data source, through ibkrio (TWS API socket protocol to IB
Gateway / TWS). Moved here from Brackfast Orders' IB connector on 2026-12-07: the gateway is now the only IB client, so
every app sees and changes the same orders (IB lets only the client that placed an order change it).

Three parts, as the gateway's two halves:

- ``IBSource``: the one connection to IB Gateway / TWS (host, port, client id from the gateway's settings; the user
  logs in there, which decides the account). ``environment`` is given ("paper", or "live" with --live): ibkrio refuses
  to connect when the account does not match (DU... is paper), so a gateway started for paper never trades live.
- ``IBBroker`` (``broker.Broker``): orders, fills, account and positions. The gateway's ids travel as IB's order
  reference; ibkrio names a bracket's legs ``<id>.tp`` / ``<id>.sl``, as the protocol. Orders of other clients / TWS
  keep their order reference, else IB's permanent id; they are shown, but IB lets only their client change them.
- ``IBMarket`` (as ``market.MarketRelay``): history through the bar cache (file ``ib``), live quotes (throttled) and
  bars (IB's 5-second real-time bars folded by ibkrio), news of the account's IB providers, the symbol search
  (reqMatchingSymbols, about one a second: the newest query wins), and the earnings reports from SEC EDGAR (sectors.py,
  as with Alpaca: they do not depend on the broker). A screener's data (assets with their sectors, snapshots of a
  watchlist; not of the whole market): ``ib_screener.py``.

Market data type "delayed": live where the account has a subscription, else 15 minutes delayed.
"""
from __future__ import annotations

import asyncio
import time
import logging
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

from ..protocol import (
	FINAL, Account, AssetData, Bar, BarData, Bars, Fill, GetBars, NewsItem, Order, Position, Quote, SnapshotData,
)
from ..ibkrio import IBKR
from ..ibkrio.config import MARKET_DATA_TYPES, IBKRConfig, is_paper_account, mask_account
from ..ibkrio.connection import PAPER_NOTICE, NotRunning
from ..ibkrio.contracts import US_PRIMARY, symbol_of
from ..ibkrio.models import (
	Bar as IBBar, BarsParams, FormingBar, GetOrdersParams, OrderClass, OrderRequest, OrderType, QueryOrderStatus,
	Quote as IBQuote, ReplaceOrderRequest, StopLoss, StreamDisconnected, StreamReady, TakeProfit, TradeUpdate,
)
from ..ibkrio.models.stream import Error as IBStreamError
from . import kinds, redact
from .ib_screener import (
	DAY_BARS, DAYS_AT_ONCE, SCAN_SYMBOL, SCANS_AT_ONCE, SNAPSHOTS_MAX, DayNumbers, LinePool, SmallFirst, day_numbers, part_of_day, premarket_day, premarket_from_bars, premarket_span, scan_request,
)

log = logging.getLogger("brackfast_gateway.ib")
SNAPSHOTS_LOGGED = 20                            # a snapshot request of this many symbols or more: its times logged

STATUS = {
	"new": "open", "accepted": "open", "pending_new": "pending", "accepted_for_bidding": "open",
	"pending_cancel": "open", "pending_replace": "open", "calculated": "open", "stopped": "open",
	"suspended": "open", "held": "held", "partially_filled": "partially_filled", "filled": "filled",
	"canceled": "canceled", "expired": "expired", "done_for_day": "expired", "rejected": "rejected",
	"replaced": "canceled",
}
TIMEFRAMES = {"1m": "1Min", "2m": "2Min", "5m": "5Min", "15m": "15Min", "30m": "30Min", "1h": "1Hour",
	"1D": "1Day", "1W": "1Week", "1M": "1Month"}
STEP = {"1m": 60, "2m": 120, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "1D": 86400, "1W": 604800,
	"1M": 2678400}
PNL_WAIT = 5.0                                   # s after connecting for IB's day P/L before the account is sent again
SEARCH_GAP = 1.1                                 # s between IB's symbol searches (IB allows about one a second)
SEARCH_KEEP = 200                                # searches' answers kept (Backspace, typing the same again)
HISTORY_AT_ONCE = 6                              # history requests open at a time on IB Gateway (IB allows 50)
TWS_PORTS = (7496, 7497)                         # TWS's own ports: it answers history requests one after the other
CANCEL_WAIT = 10.0                               # s: until IB confirmed cancels before a close (IB rejects it meanwhile)
NEWS_FRESH = 30.0                                # s: a symbol's kept headlines answer without asking IB again
NEWS_OVERLAP = timedelta(minutes=15)             # asked again from this long before the newest kept headline
NEWS_SYMBOLS = 300                               # symbols (and the whole market) whose headlines are kept
NEWS_ITEMS = 2000                                # headlines kept per symbol
WARM_DELAY = 5.0                                 # s after the start: the earnings reports' companies asked (sectors.py)
WARM_TICK = 30 * 60.0                            # s: ... again this often (new reports; sectors.EARN_SCAN)
ASSETS_KEEP = timedelta(hours=12)                # the symbol directory (the assets) read again after this
ASSET_SYMBOL = re.compile(r"^[A-Z][A-Z0-9.]{0,9}$")   # what IB and the protocol can write (not Nasdaq's "ABR$D")

CACHE_SOURCE = "ib"                              # the bar cache's file for IB's history (ib.sqlite)
CACHE_SETTLE = timedelta(minutes=30)             # bars newer than this (and the cache's own 15 min) are always asked from
                                                 # IB: an account without live data has its history later too
CACHE_ALIGNED = timedelta(minutes=30)            # IB's bars up to this length start at multiples of it (UTC)
CACHE_RTH = " rth"                               # after the cache's timeframe of bars of the regular session only


def history_at_once(port: int) -> int:
	"""How many history requests may be open at a time: several on IB Gateway, one on TWS (told by its port: the
	API does not say which of the two answers)."""
	return 1 if port in TWS_PORTS else HISTORY_AT_ONCE


def regular_only(step: timedelta) -> bool:
	"""Whether bars of this length are of the regular session only (IB's useRTH; 2026-12-02): a day or longer, as
	Alpaca's and the charts' daily bars (open at 9:30, close at 16:00; a screen's gap is against that close). IB's
	daily bars outside RTH run 4:00 - 20:00: another open and close. Intraday bars: all hours, the session is the
	client's choice."""
	return step >= timedelta(days=1)


def cache_clock() -> datetime:
	"""The bar cache's clock for IB: CACHE_SETTLE behind (bars that new always come from IB)."""
	return _now() - CACHE_SETTLE


def _now() -> datetime:
	return datetime.now(timezone.utc)


def _f(x: Any) -> float | None:
	return None if x is None else float(x)


def _dec(x: float | None) -> Decimal | None:
	return None if x is None else Decimal(str(x))


def bracket_request(entry: Order, tp: Order, sl: Order, stop_loss_limit: float | None) -> OrderRequest:
	"""ibkrio's bracket for the gateway's checked orders. The entry: market, limit, stop or stop limit."""
	kind = {"market": OrderType.MARKET, "limit": OrderType.LIMIT, "stop": OrderType.STOP,
		"stop_limit": OrderType.STOP_LIMIT}[entry.type]
	return OrderRequest(symbol=entry.symbol, side=entry.side, type=kind, time_in_force=entry.tif, qty=_dec(entry.qty),
		limit_price=_dec(entry.limit_price), stop_price=_dec(entry.stop_price), client_order_id=entry.id,
		order_class=OrderClass.BRACKET, take_profit=TakeProfit(limit_price=_dec(tp.limit_price)),
		stop_loss=StopLoss(stop_price=_dec(sl.stop_price), limit_price=_dec(stop_loss_limit)))


def oco_request(tp: Order, sl: Order, stop_loss_limit: float | None) -> OrderRequest:
	"""ibkrio's OCO: take profit (order reference ``id``) and stop loss (``id.sl``) in one OCA group, the exits' side."""
	return OrderRequest(symbol=tp.symbol, side=tp.side, type=OrderType.LIMIT, time_in_force=tp.tif,
		qty=_dec(tp.qty), client_order_id=tp.id, order_class=OrderClass.OCO,
		take_profit=TakeProfit(limit_price=_dec(tp.limit_price)),
		stop_loss=StopLoss(stop_price=_dec(sl.stop_price), limit_price=_dec(stop_loss_limit)))


def single_request(order: Order, extended_hours: bool = False) -> OrderRequest:
	kw = dict(time_in_force=order.tif, client_order_id=order.id, extended_hours=extended_hours)
	s, side, qty = order.symbol, order.side, order.qty
	return {
		"market": lambda: OrderRequest.market(s, side, qty, **kw),
		"limit": lambda: OrderRequest.limit(s, side, qty, order.limit_price, **kw),
		"stop": lambda: OrderRequest.stop(s, side, qty, order.stop_price, **kw),
		"stop_limit": lambda: OrderRequest.stop_limit(s, side, qty, order.stop_price, order.limit_price, **kw),
	}[order.type]()


class IBSource:
	"""The one connection to IB Gateway / TWS, shared by the broker and the market data."""

	def __init__(self, host: str = "127.0.0.1", port: int = 4002, client_id: int = 31, *, environment: str = "paper",
			ibkr: Any = None) -> None:
		self.host, self.port, self.client_id = host, port, client_id
		self.config = IBKRConfig(path=Path(), environment=environment, host=host, port=port, client_id=client_id,
			market_data_type=MARKET_DATA_TYPES["delayed"])
		self.environment = environment
		self.ibkr: Any = ibkr if ibkr is not None else IBKR(self.config, history_at_once=history_at_once(port))
		self._closing = asyncio.Event()
		self._opened = False

	@property
	def url(self) -> str:
		return f"{self.host}:{self.port} (client id {self.client_id})"

	async def open(self, on_wait: Callable[[str], None] = lambda text: None) -> None:
		"""Connected, retrying (1 - 10 s) until IB Gateway / TWS answers; a wrong account (live for a paper gateway)
		stops at once."""
		backoff = 1.0
		while not self._closing.is_set():
			try:
				await self._unless_closing(self.ibkr.open())
				break
			except Exception as exc:
				if "configured for" in str(exc) or "not managed" in str(exc):
					# ibkrio: the account is not the environment's (its text has the whole account number)
					raise RuntimeError(f"IB Gateway / TWS is not logged in to a {self.environment} account") from None
				if getattr(exc, "code", None) == PAPER_NOTICE:     # (a new paper login: its first time, a beta user's)
					on_wait("IB Gateway / TWS: accept the paper trading notice in its window, then it connects")
				else:
					on_wait(f"IB Gateway / TWS not running? No answer at {self.host}:{self.port}; trying again"
						if isinstance(exc, NotRunning) else f"cannot reach IB Gateway / TWS at {self.url}: {exc}")
				try:
					await asyncio.wait_for(self._closing.wait(), backoff)
				except TimeoutError:
					pass
				backoff = min(backoff * 2, 10.0)
		if self._closing.is_set():
			raise RuntimeError("stopped")
		self._opened = True
		if self.ibkr.account:
			redact.account(self.ibkr.account)        # shortened in every log line from now on
		if is_paper_account(self.ibkr.account) != (self.environment == "paper"):   # (ibkrio checks it; once more)
			await self.ibkr.close()
			self._opened = False
			raise RuntimeError(f"IB account {mask_account(self.ibkr.account)} is not a {self.environment} account")

	async def _unless_closing(self, awaitable) -> None:
		"""``awaitable``, given up when the gateway stops: a try to connect may wait behind the market data's (each
		about 2 s on Windows while nothing listens), and Quit waited for all of them (2026-12-18)."""
		task = asyncio.ensure_future(awaitable)
		closing = asyncio.ensure_future(self._closing.wait())
		try:
			await asyncio.wait({task, closing}, return_when=asyncio.FIRST_COMPLETED)
		finally:
			closing.cancel()
		if not task.done():
			task.cancel()
			await asyncio.gather(task, return_exceptions=True)
			raise RuntimeError("stopped")
		task.result()

	async def close(self) -> None:
		self._closing.set()
		if self._opened:
			self._opened = False
			await self.ibkr.close()


class IBBroker:
	"""The account at IB: its orders (this client's and the others'), fills, account and positions."""

	name = "ibkr"

	def __init__(self, source: IBSource, *, on_order: Callable[[Order], None] = lambda o: None,
			on_fill: Callable[[Order, Fill], None] = lambda o, f: None, on_state: Callable[[], None] = lambda: None,
			on_event: Callable[[str, str], None] = lambda level, text: None) -> None:
		self.source = source
		self.on_order, self.on_fill, self.on_state, self.on_event = on_order, on_fill, on_state, on_event
		self.on_account: Callable[[], None] = lambda: None     # the account changed (the day P/L came): sent again
		self.on_past_fills: Callable[[list[Fill]], None] = lambda fills: None   # the day's fills from before the start
		# why it still waits for IB Gateway / TWS at the start (not running, the paper notice): the core puts it into
		# Status.text too, so the clients can say it (2026-12-22)
		self.on_wait: Callable[[str], None] = lambda text: self.on_event("warning", text)
		self.orders: dict[str, Order] = {}
		self._ib_ids: dict[str, str] = {}        # gateway id -> ibkrio order id (IB permanent id)
		self._gw_ids: dict[str, str] = {}        # ibkrio order id -> gateway id
		self._origins: dict[str, str] = {}       # gateway id -> the client that sent it
		self._executions: set[str] = set()
		self._positions: dict[str, Position] = {}
		self._tasks: set[asyncio.Task] = set()
		self._ready = False

	@property
	def ibkr(self) -> Any:
		return self.source.ibkr

	@property
	def environment(self) -> str:
		return self.source.environment

	@property
	def connected(self) -> bool:
		return self._ready and self.ibkr.orders.is_ready

	def _spawn(self, coro) -> asyncio.Task:
		task = asyncio.get_running_loop().create_task(coro)
		self._tasks.add(task)
		task.add_done_callback(self._done)
		return task

	def _done(self, task: asyncio.Task) -> None:
		self._tasks.discard(task)
		if not task.cancelled() and task.exception() is not None:
			log.error("IB task failed", exc_info=task.exception())

	async def start(self) -> None:
		ibkr = self.ibkr
		ibkr.client.add_listener(self._on_client)
		ibkr.orders.on_trade_update(self._on_update)
		await self.source.open(lambda text: self.on_wait(text))
		await ibkr.orders.start()
		self._ready = True
		ibkr.trading.daily_pnl()                     # asked now: the day P/L (last_equity) ready sooner
		await self._load()
		# ibkrio reconnects by itself; the orders stream's ready event (again) then brings the orders anew
		ibkr.orders.on_ready(lambda _m: (self.on_state(), self._spawn(self._load())))
		# the status from the orders stream's own disconnect: it is not ready only then (2026-12-22: told from the
		# client's, which comes first, the status still said connected, and Charts' light stayed green)
		ibkr.orders.on_disconnected(lambda _m: self.on_state())
		self._spawn(self._account_with_pnl())
		self.on_event("info", f"connected to IB Gateway / TWS at {self.source.url}: {self.environment} account "
			f"{mask_account(ibkr.account)}")

	async def close(self) -> None:
		self._ready = False
		for task in list(self._tasks):
			task.cancel()
		if self._tasks:
			await asyncio.gather(*self._tasks, return_exceptions=True)
		await self.source.close()

	def _on_client(self, msg: Any) -> None:
		if type(msg) is StreamDisconnected and self._ready:
			self.on_event("warning", f"IB Gateway / TWS disconnected ({self.source.url}); reconnecting")
			# (the status: from the orders stream's on_disconnected, start: it is still ready here)

	async def _load(self) -> None:
		"""The open orders (all clients' and TWS's), as after connecting again; then the day's executions as fills
		(asked for 2026-12-15: after a start the charts showed no markers for the day's trades)."""
		try:
			for top in await self.ibkr.trading.get_orders(GetOrdersParams(status=QueryOrderStatus.OPEN, nested=True,
					limit=500)):
				for o in (top, *(top.legs or ())):
					self._publish(o)
		except Exception as exc:
			self.on_event("warning", f"IB orders: {exc}")
		try:
			fills = []
			for ex in await self.ibkr.trading.get_executions():
				if ex.exec_id in self._executions or ex.contract.sec_type not in ("STK", "CRYPTO"):
					continue
				self._executions.add(ex.exec_id)
				ib_id = str(ex.perm_id) if ex.perm_id else f"{ex.client_id}.{ex.order_id}"
				gid = self._gw_ids.get(ib_id, ib_id)
				order = self.orders.get(gid)
				fills.append(Fill(order_id=gid, symbol=symbol_of(ex.contract), side="buy" if ex.side == "BOT" else "sell",
					qty=float(ex.shares), price=float(ex.price), ts=ex.time, role=order.role if order is not None else "simple"))
			if fills:
				self.on_past_fills(fills)
		except Exception as exc:
			log.info("IB executions: %s", exc)

	async def _account_with_pnl(self) -> None:
		"""The account again as soon as IB's day P/L has settled (its last_equity without IB's previous-day equity:
		ibkrio's daily_pnl), not only at the next refresh: Day in the apps about 1 s after connecting, not 5 - 6."""
		try:
			if await self.ibkr.trading.wait_daily_pnl(PNL_WAIT) is not None:
				self.on_account()
		except asyncio.CancelledError:
			raise
		except Exception as exc:
			log.info("day P/L: %s", exc)

	# -- account / positions ----------------------------------------------------------------

	async def account(self) -> Account:
		acc = await self.ibkr.trading.get_account()
		return Account(account=acc.account_number, currency=acc.currency, equity=float(acc.equity or 0),
			last_equity=float(acc.last_equity or 0), cash=float(acc.cash or 0), buying_power=float(acc.buying_power or 0))

	async def positions(self) -> dict[str, Position]:
		fresh = {}
		for p in await self.ibkr.trading.get_positions():
			qty = float(p.qty)
			if not qty:
				continue
			fresh[p.symbol] = Position(symbol=p.symbol, qty=-abs(qty) if p.side == "short" else qty,
				avg_price=float(p.avg_entry_price or 0), current_price=float(p.current_price or 0),
				market_value=float(p.market_value or 0), unrealized_pl=float(p.unrealized_pl or 0))
		self._positions = fresh
		return fresh

	# -- orders ---------------------------------------------------------------------------

	def working(self, symbol: str | None = None) -> list[Order]:
		return [o for o in self.orders.values() if o.status not in FINAL and (symbol is None or o.symbol == symbol)]

	def _gw_id(self, o: Any) -> str:
		gid = self._gw_ids.get(o.id)
		if gid is None:
			gid = o.client_order_id or o.id
			self._gw_ids[o.id] = gid
			self._ib_ids[gid] = o.id
		return gid

	def _ib_id(self, gid: str) -> str:
		return self._ib_ids.get(gid, gid)

	def _publish(self, o: Any) -> None:
		"""ibkrio's Order -> the gateway's Order (reported when it changed)."""
		gid = self._gw_id(o)
		role, parent, legs = "simple", "", []
		if o.order_class == "oco":                # exits in an OCA group: take profit id, stop loss id.sl
			role = "take_profit" if o.type == "limit" else "stop_loss"
			if role == "stop_loss" and gid.endswith(".sl"):
				parent = gid[:-3]
			elif role == "take_profit":
				legs = [lid for lid in (f"{gid}.sl",) if lid in self.orders]
				legs += [leg_gid for leg in (o.legs or ()) if (leg_gid := self._gw_id(leg)) not in legs]
		elif o.parent_id:
			parent = self._gw_ids.get(o.parent_id, o.parent_id)
			role = "take_profit" if o.type == "limit" else "stop_loss"
		else:
			legs = [lid for lid, lo in self.orders.items() if lo.parent_id == gid]
			legs += [leg_gid for leg in (o.legs or ()) if (leg_gid := self._gw_id(leg)) not in legs]
			if legs:
				role = "entry"
		status = STATUS.get(o.status, "open")
		old = self.orders.get(gid)
		if old is not None and old.status in FINAL and status not in FINAL:
			return                               # an older state, late
		ours = o.client_id == self.source.client_id
		origin = self._origins.get(gid) or self._origins.get(parent) or ("gateway" if ours else "external")
		order = Order(id=gid, symbol=o.symbol, side=o.side, type=o.type, qty=float(o.qty or 0), status=status,
			role=role, parent_id=parent, leg_ids=legs, limit_price=_f(o.limit_price), stop_price=_f(o.stop_price),
			tif=o.time_in_force, filled_qty=float(o.filled_qty or 0), avg_fill_price=_f(o.filled_avg_price),
			origin=origin, reason=o.reason or "", broker_id=o.id, created_at=o.created_at,
			updated_at=o.updated_at or _now(), extended_hours=bool(o.extended_hours))
		if old is not None and _comparable(old) == _comparable(order):
			return
		self.orders[gid] = order
		self.on_order(order)
		if parent and parent in self.orders and gid not in self.orders[parent].leg_ids:
			entry = self.orders[parent]                 # a leg seen after its entry: the entry gets its link
			entry.leg_ids = [*entry.leg_ids, gid]
			if entry.role == "simple":
				entry.role = "entry"
			self.on_order(entry)

	def _on_update(self, u: TradeUpdate) -> None:
		self._publish(u.order)
		if u.event in ("fill", "partial_fill") and u.qty and u.price is not None:
			key = u.execution_id or f"{u.order.id}:{u.order.filled_qty}"
			if key not in self._executions:
				self._executions.add(key)
				gid = self._gw_id(u.order)
				order = self.orders.get(gid)
				if order is not None:
					self.on_fill(order, Fill(order_id=gid, symbol=u.order.symbol, side=u.order.side, qty=float(u.qty),
						price=float(u.price), ts=u.timestamp or _now(), role=order.role))

	async def _submit(self, req: OrderRequest, *orders: Order) -> str | None:
		for o in orders:
			self._origins[o.id] = o.origin
		try:
			top = await self.ibkr.trading.submit_order(req)
		except Exception as exc:
			return str(exc) or type(exc).__name__
		for o in (top, *(top.legs or ())):
			self._publish(o)
		return None

	async def submit_bracket(self, entry: Order, tp: Order, sl: Order, stop_loss_limit: float | None) -> str | None:
		return await self._submit(bracket_request(entry, tp, sl, stop_loss_limit), entry, tp, sl)

	async def submit_oco(self, tp: Order, sl: Order, stop_loss_limit: float | None) -> str | None:
		return await self._submit(oco_request(tp, sl, stop_loss_limit), tp, sl)

	async def submit_order(self, order: Order, extended_hours: bool = False) -> str | None:
		return await self._submit(single_request(order, extended_hours), order)

	async def replace(self, order: Order, *, qty: float | None, limit_price: float | None,
			stop_price: float | None) -> str | None:
		try:
			await self.ibkr.trading.replace_order(self._ib_id(order.id), ReplaceOrderRequest(qty=_dec(qty),
				limit_price=_dec(limit_price), stop_price=_dec(stop_price)))
		except Exception as exc:
			return str(exc) or type(exc).__name__
		return None                                  # IB keeps the order; its update reports the new price

	async def cancel(self, order: Order) -> str | None:
		"""An order; an order of an OCO with its partner (IB cancels an OCA group's orders one by one)."""
		if order.status in FINAL:
			return f"already {order.status}"
		try:
			for gid in self._oco_pair(order.id):
				if gid == order.id or self.orders[gid].status not in FINAL:
					await self.ibkr.trading.cancel_order(self._ib_id(gid))
		except Exception as exc:
			return str(exc) or type(exc).__name__
		return None                                  # the update reports the cancel

	def _oco_pair(self, gid: str) -> list[str]:
		o = self.orders.get(gid)
		if o is None:
			return [gid]
		if o.role == "take_profit" and not o.parent_id:
			return [gid, *(lid for lid in o.leg_ids if lid in self.orders)]
		parent = self.orders.get(o.parent_id)
		if o.role == "stop_loss" and parent is not None and parent.role == "take_profit":
			return [gid, parent.id]
		return [gid]

	async def wait_canceled(self, orders: list[Order], timeout: float = CANCEL_WAIT) -> bool:
		"""Until IB confirmed the orders' cancels (IB rejects a close meanwhile), at most ``timeout`` s."""
		loop = asyncio.get_running_loop()
		end = loop.time() + timeout
		while loop.time() < end:
			if all(self.orders.get(o.id, o).status in FINAL for o in orders):
				return True
			await asyncio.sleep(0.2)
		return False

	async def close_position(self, symbol: str, origin: str) -> Order:
		ib_order = await self.ibkr.trading.close_position(symbol)
		self._origins[self._gw_id(ib_order)] = origin
		self._publish(ib_order)
		return self.orders[self._gw_id(ib_order)]

	async def flatten(self) -> int:
		"""Every order cancelled (IB's global cancel: other clients' and TWS's too), then, once IB confirmed the
		cancels, every position closed at market; a symbol that fails does not stop the others."""
		working = self.working()
		if working:
			await self.ibkr.trading.cancel_all_orders()
			await self.wait_canceled(working)
		failed, closing = [], 0
		for symbol, p in list((await self.positions()).items()):
			try:
				await self.ibkr.trading.close_position(symbol)
				closing += 1
			except Exception as exc:
				failed.append(f"{symbol}: {exc}")
		if failed:
			raise RuntimeError("; ".join(failed))
		return closing

	async def poll(self, fetch_missing: bool = True) -> None:
		pass                                         # IB reports every change of an order itself

	def on_quote(self, quote: Quote) -> None:
		pass


class IBMarket:
	"""IB's market data for the gateway (``market.MarketRelay``'s methods)."""

	provider = "IB"
	feed = ""
	source = CACHE_SOURCE

	def __init__(self, source: IBSource, *, quote_interval: float = 0.1, cache: Any = None, sectors: Any = None,
			publish: Callable[[str, str, Any], None] = lambda kind, symbol, msg: None,
			directory: Callable[..., Any] = kinds.listing, clock: Callable[[], datetime] = lambda: _now()) -> None:
		from .sectors import Sectors
		self.ib = source
		self.directory = directory                # the assets: (get, log) -> symbol -> (name, exchange, kind) (tests: a stub)
		self.clock = clock
		self._assets: tuple[datetime, list[AssetData]] | None = None      # (when read, the list)
		self._sectored: tuple[int, list[AssetData], list[AssetData]] | None = None   # (sectors' version, list, with them)
		self._lines = LinePool(lambda symbol: self.ibkr.data.open_day_line(symbol))
		self._days: dict[str, tuple[tuple, DayNumbers]] = {}    # symbol -> (part_of_day, its numbers from daily bars)
		self._premarket: dict[str, tuple[date, float]] = {}    # symbol -> (the day, its pre-market volume from bars)
		self._days_gate = SmallFirst(DAYS_AT_ONCE)   # (a watchlist's symbols before a screen's hundreds)
		self._scan_gate = asyncio.Semaphore(SCANS_AT_ONCE)
		self.cache = cache                        # a BarCache with cache_clock (None: every request goes to IB)
		self.sectors = sectors if sectors is not None else Sectors(None, enabled=False)
		self.publish = publish
		self.on_state: Callable[[], None] = lambda: None
		self.quote_interval = quote_interval
		self.news = False                         # the account has news providers (asked at the start, and again
		                                          # after every reconnect)
		self.on_features: Callable[[], None] = lambda: None   # ``features`` changed (the gateway sets it)
		self._started = False
		self._news_kept: dict[tuple[str, ...], KeptNews] = {}    # the symbols asked -> their headlines (``get_news``)
		self._quote_refs: dict[str, int] = {}
		self._bar_refs: dict[str, int] = {}
		self._quotes: dict[str, IBQuote] = {}     # the newest quote not sent yet
		self._names: dict[str, str] = {}
		self._seen: set[str] = set()              # symbols asked for: their companies' earnings reports wanted
		self._search_n = 0                        # the newest search's number (an older one waiting gives up)
		self._search_at = -SEARCH_GAP             # (loop time) the last search sent to IB
		self._search_lock = asyncio.Lock()
		self._searched: dict[str, list[AssetData]] = {}
		self._tasks: list[asyncio.Task] = []
		self._listening = False

	@property
	def ibkr(self) -> Any:
		return self.ib.ibkr

	@property
	def features(self) -> tuple[str, ...]:
		out = ("assets", "snapshots", "scanner", "symbol_search", "sectors", "earnings") + (
			("news", "news_range") if self.news else ())       # news_range: up to a past time (2026-12-16, replay)
		return out if self.sectors.enabled else tuple(f for f in out if f not in ("earnings", "sectors"))

	@property
	def connected(self) -> bool:
		return self.ibkr.stocks.is_ready

	@property
	def symbols(self) -> int:
		return len(self._quote_refs.keys() | self._bar_refs.keys())

	def _listen(self) -> None:
		if self._listening:
			return
		self._listening = True
		stocks = self.ibkr.stocks
		stocks.on(IBQuote, self._on_quote)
		stocks.on(IBBar, self._on_bar)
		stocks.on(FormingBar, self._on_bar)
		self.ibkr.client.add_listener(self._on_client)
		stocks.on(StreamReady, self._on_ready)
		stocks.on(IBStreamError, lambda e: log.warning("%s market data: %s (%s)", e.symbol or "", e.msg, e.code))

	async def check(self) -> None:
		pass

	def _on_client(self, msg: Any) -> None:
		if type(msg) is StreamDisconnected:
			self._lines.drop_all()                # the snapshots' held lines are gone with the connection

	def _on_ready(self, _msg: Any) -> None:
		"""ibkrio connected again (IB Gateway / TWS closed and started again): the news providers asked anew, as
		at the start (2026-12-23: they stayed what they were at the start)."""
		if self._started:
			task = asyncio.get_running_loop().create_task(self._renew_news())
			self._tasks.append(task)
			task.add_done_callback(lambda t: t in self._tasks and self._tasks.remove(t))

	async def _ask_news(self, fresh: bool = False) -> bool:
		"""Whether the account has news providers: two tries of 5 s; no answer: what was known (False at first)."""
		for attempt in range(2):                  # news: only where the account has a provider
			try:
				return bool(await self.ibkr.data.get_news_providers(timeout=5.0, fresh=fresh))
			except Exception as exc:              # no answer in time: once more, else as before until a reconnect
				log.warning("news providers (attempt %d): %s", attempt + 1, exc or type(exc).__name__)
		return self.news

	async def _renew_news(self) -> None:
		news = await self._ask_news(fresh=True)
		if news != self.news:
			self.news = news
			self._news_kept.clear()
			self.on_features()

	async def start(self) -> None:
		self._listen()
		await self.ibkr.stocks.start()
		self.on_state()
		self.news = await self._ask_news()
		self._started = True
		loop = asyncio.get_running_loop()
		self._tasks = [loop.create_task(self._quote_loop())]
		if self.sectors.enabled:
			self._tasks.append(loop.create_task(self._warm_loop()))

	async def stop(self) -> None:
		for task in self._tasks:
			task.cancel()
		await self._lines.stop()
		if self.cache is not None:
			self.cache.close()

	async def _warm_loop(self, delay: float = WARM_DELAY) -> None:
		"""The companies' sectors and earnings reports read from SEC EDGAR in the background (sectors.py), as with
		Alpaca: the assets' (``get_assets`` wants them), else, where the symbol directory cannot be read, every company
		in the SEC's ticker list (it comes first)."""
		await asyncio.sleep(delay)
		while True:
			try:
				await self.get_assets()
				wait = WARM_TICK
			except asyncio.CancelledError:
				raise
			except Exception as exc:
				log.warning("assets: %s", exc)
				try:
					self.sectors.want(sorted(self.sectors.tickers) or sorted(self._seen))
				except Exception as exc:
					log.warning("sectors: %s", exc)
				wait = WARM_TICK if self.sectors.tickers else 60.0
			await asyncio.sleep(wait)

	# -- live -------------------------------------------------------------------------------

	def _refs(self, refs: dict[str, int], symbols: list[str], delta: int, kind: str) -> None:
		stocks = self.ibkr.stocks
		for s in symbols:
			n = refs.get(s, 0) + delta
			if delta > 0 and n == 1:
				stocks.subscribe(kind, s)
				self._seen.add(s)
			elif delta < 0 and n <= 0 and s in refs:
				stocks.unsubscribe(kind, s)
				if kind == "quotes":
					self._quotes.pop(s, None)
			if n > 0:
				refs[s] = n
			else:
				refs.pop(s, None)

	def add(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		if quotes:
			self._refs(self._quote_refs, symbols, +1, "quotes")
		if bars:
			self._refs(self._bar_refs, symbols, +1, "bars")

	def remove(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		if quotes:
			self._refs(self._quote_refs, symbols, -1, "quotes")
		if bars:
			self._refs(self._bar_refs, symbols, -1, "bars")

	def _on_quote(self, q: IBQuote) -> None:
		if q.symbol in self._quote_refs:
			self._quotes[q.symbol] = q           # sent by _quote_loop, the newest only

	async def _quote_loop(self) -> None:
		while True:
			await asyncio.sleep(self.quote_interval)
			quotes, self._quotes = self._quotes, {}
			for symbol, q in quotes.items():
				self.publish("quote", symbol, Quote(symbol=symbol, ts=q.timestamp, bid=q.bid_price, bid_size=q.bid_size,
					ask=q.ask_price, ask_size=q.ask_size))

	def _on_bar(self, b: IBBar | FormingBar) -> None:
		if b.symbol in self._bar_refs:
			self.publish("bar", b.symbol, Bar(symbol=b.symbol, ts=b.timestamp, open=b.open, high=b.high, low=b.low,
				close=b.close, volume=b.volume, complete=type(b) is IBBar))

	def latest_quote(self, symbol: str) -> Quote | None:
		return None

	# -- history ----------------------------------------------------------------------------

	async def get_bars(self, cmd: GetBars) -> Bars:
		symbol = cmd.symbol.upper()
		if cmd.timeframe not in TIMEFRAMES:
			return Bars(request_id=cmd.request_id, symbol=symbol, timeframe=cmd.timeframe, bars=[],
				text=f"unknown timeframe {cmd.timeframe!r}")
		self._seen.add(symbol)
		end = cmd.end or _now()
		step = timedelta(seconds=STEP[cmd.timeframe])
		if "/" in symbol and step < timedelta(days=1):     # crypto trades around the clock: no nights, no weekends
			start = cmd.start or end - step * cmd.limit * 1.1
		else:
			start = cmd.start or end - (max(step * cmd.limit * 3, timedelta(days=5)) if step < timedelta(days=1)
				else step * cmd.limit * 1.6 + timedelta(days=7))
		try:
			rows = await self._rows(symbol, cmd.timeframe, start, end, cmd.limit)
		except Exception as exc:
			return Bars(request_id=cmd.request_id, symbol=symbol, timeframe=cmd.timeframe, bars=[], text=str(exc))
		return Bars(request_id=cmd.request_id, symbol=symbol, timeframe=cmd.timeframe, bars=rows[-cmd.limit:],
			name=await self._name(symbol))

	async def _rows(self, symbol: str, timeframe: str, start: datetime, end: datetime, limit: int) -> list[BarData]:
		"""IB's bars with start <= ts <= end, the newest ``limit``, oldest first, through the bar cache; raises IB's
		error."""
		step = timedelta(seconds=STEP[timeframe])
		failed: list[Exception] = []
		rth = regular_only(step)

		async def ask(lo: datetime, hi: datetime, n: int) -> list[BarData]:
			try:
				out = await self.ibkr.data.get_stock_bars(BarsParams(symbols=[symbol], timeframe=TIMEFRAMES[timeframe],
					start=lo, end=hi, limit=n, feed=None, rth=rth))
			except Exception as exc:
				failed.append(exc)
				raise
			rows = [BarData(b.timestamp, b.open, b.high, b.low, b.close, b.volume) for b in out.get(symbol, ())]
			rows.reverse()
			return rows[:n]

		async def fetch(lo: datetime, hi: datetime, n: int) -> list[BarData]:
			"""IB's newest ``n`` bars with lo <= ts <= hi, newest first; fewer: there are no more. The cache keeps
			"no more" for good, and IB may answer with less than it has (daily bars: ibkrio goes on from the oldest
			that came), so fewer intraday bars than asked are believed only once a request for the time before
			the oldest one came back empty."""
			rows = await ask(lo, hi, n)
			while rows and len(rows) < n and step < timedelta(days=1):
				below = rows[-1].ts - timedelta(seconds=1)
				more = await ask(lo, below, n - len(rows)) if below > lo else []
				if not more:
					break
				rows += more
			return rows

		cache = self.cache if self.cache is not None and self.cache.enabled else None
		if cache is None:
			rows = await fetch(start, end, limit)
		else:
			try:
				# (bars of the regular session under a timeframe of their own: those of all hours kept before
				# 2026-12-02 are not read again, and go when the file is pruned)
				rows = await cache.get(CACHE_SOURCE, symbol, timeframe + (CACHE_RTH if rth else ""), step, start,
					end, limit, fetch, aligned=step <= CACHE_ALIGNED)
			except Exception as exc:
				if failed:                           # IB's own error: not asked a second time
					raise
				log.warning("bar cache: %s; asking IB", exc)     # the cache must never cost a chart its bars
				rows = await fetch(start, end, limit)
		rows.reverse()
		return rows

	async def _name(self, symbol: str) -> str:
		"""The contract's long name (ibkrio keeps resolved contracts: no second request); "" when IB has none."""
		if symbol not in self._names:
			try:
				self._names[symbol] = (await self.ibkr.trading.get_asset(symbol)).name or ""
			except Exception as exc:
				log.info("asset %s: %s", symbol, exc)
				return ""
		return self._names[symbol]

	# -- a screener's data (ib_screener.py) ---------------------------------------------------

	async def get_assets(self) -> list[AssetData]:
		"""Every listed US security of Nasdaq Trader's directory, by symbol, with its name, exchange and kind, and its
		sector and industry as far as SEC EDGAR has told them (``sectors.py``); kept ASSETS_KEEP. Raises when the
		directory could not be read and none is kept."""
		now = self.clock()
		if self._assets is None or now - self._assets[0] >= ASSETS_KEEP:
			listed = await self.directory(kinds.http_text, log)
			if listed:
				assets = [AssetData(symbol=s, name=name, exchange=exchange, kind=kind)
					for s, (name, exchange, kind) in sorted(listed.items()) if ASSET_SYMBOL.match(s)]
				for a in assets:
					self._names.setdefault(a.symbol, a.name)
				self._assets = (now, assets)
				log.info("assets: %d symbols from Nasdaq Trader's directory", len(assets))
			elif self._assets is None:
				raise RuntimeError("Nasdaq Trader's symbol directory could not be read")
		assets = self._assets[1]
		self.sectors.want([a.symbol for a in assets if a.kind != "etf"])
		return self._with_sectors(assets)

	def _with_sectors(self, assets: list[AssetData]) -> list[AssetData]:
		"""The list with each asset's sector and industry as ``sectors`` knows them now (made again when it learnt
		more), as ``market.MarketRelay``'s."""
		version = self.sectors.version
		if self._sectored is None or self._sectored[0] != version or self._sectored[1] is not assets:
			out = []
			for a in assets:
				sector, industry = self.sectors.of(a.symbol)
				out.append(AssetData(a.symbol, a.name, a.exchange, a.short, a.kind, sector, industry) if sector else a)
			self._sectored = (version, assets, out)
		return self._sectored[2]

	async def get_snapshots(self, symbols: list[str]) -> tuple[list[SnapshotData], str]:
		"""A watchlist's numbers of the day (SNAPSHOTS_MAX symbols at most: no whole market on IB, ib_screener.py),
		from market data lines (``LinePool``: held while asked for), with the previous day's volume and outside the
		session the last regular close from the daily bars (``day_numbers``), and the pre-market volume
		(``_premarket_volumes``); "delayed" when IB sent delayed numbers (no subscription), else "realtime"."""
		from .market import snapshot_data
		symbols = list(dict.fromkeys(s.upper() for s in symbols))
		if len(symbols) > SNAPSHOTS_MAX:
			raise ValueError(f"IB: at most {SNAPSHOTS_MAX} symbols at once ({len(symbols)} asked); IB Gateway stops "
				"answering after too many requests")
		self._seen.update(symbols)                   # (their earnings reports wanted, as a chart's symbols')
		t0 = time.monotonic()
		took: dict[str, float] = {}

		async def timed(name: str, work: Any) -> Any:
			out = await work
			took[name] = time.monotonic() - t0
			return out
		days_missing = sum(1 for s in symbols if (self._days.get(s) or ("",))[0] != part_of_day(self.clock()))
		snaps, days = await asyncio.gather(timed("lines", self._lines.get(symbols)),
			timed("days", self._day_numbers(symbols)))
		if not snaps and self._lines.error is not None:
			raise self._lines.error
		t1 = time.monotonic()
		pm_before = len(self._premarket)
		premarket = await self._premarket_volumes([s for s in symbols if s in snaps], days)
		if len(symbols) >= SNAPSHOTS_LOGGED:         # where a screen's time goes (asked for 2026-12-15)
			log.info("snapshots: %d symbols in %.1f s (lines %.1f s, daily bars %.1f s for %d, pre-market %.1f s for %d)",
				len(symbols), time.monotonic() - t0, took.get("lines", 0.0), took.get("days", 0.0), days_missing,
				time.monotonic() - t1, len(self._premarket) - pm_before)
		in_pre = part_of_day(self.clock())[1] == "pre"
		out: list[SnapshotData] = []
		for symbol in symbols:
			snap = snaps.get(symbol)
			data = snapshot_data(symbol, snap) if snap is not None else None
			if data is None:
				continue
			day = days.get(symbol) or DayNumbers()
			data.prev_volume, data.close, data.close_time = day.prev_volume, day.close, day.close_time
			if symbol in premarket:
				data.premarket_volume = premarket[symbol]
			elif in_pre and premarket_day(self.clock(), day.close_time) == part_of_day(self.clock())[0]:
				data.premarket_volume = data.volume      # during the pre-market today's volume is all pre-market
			out.append(data)
		return out, "delayed" if any(s.delayed for s in snaps.values()) else "realtime"

	async def _day_numbers(self, symbols: list[str]) -> dict[str, DayNumbers]:
		"""Each symbol's numbers from its daily bars (``day_numbers``), asked once per part of the day; a symbol
		whose bars fail has none (its snapshot stays)."""
		now = self.clock()
		key = part_of_day(now)
		out: dict[str, DayNumbers] = {}

		async def one(symbol: str) -> None:
			async with self._days_gate.of(len(missing)):
				try:
					rows = await self._rows(symbol, "1D", now - timedelta(days=DAY_BARS * 2 + 7), now, DAY_BARS)
				except Exception as exc:
					log.info("daily bars %s: %s", symbol, exc)
					return
			found = day_numbers(rows, now)
			self._days[symbol] = (key, found)
			out[symbol] = found

		missing = []
		for symbol in symbols:
			kept = self._days.get(symbol)
			if kept is not None and kept[0] == key:
				out[symbol] = kept[1]
			else:
				missing.append(symbol)
		if missing:
			await asyncio.gather(*(one(s) for s in missing))
		return out

	async def _premarket_volumes(self, symbols: list[str], days: dict[str, DayNumbers]) -> dict[str, float]:
		"""Each symbol's pre-market volume (``premarket_day``'s, 4:00 - 9:30 New York) from its 30 minute bars of all
		hours, asked once per symbol and day; not during today's pre-market (the line's own volume is it then), nor
		for a symbol whose bars fail."""
		now = self.clock()
		today, part = part_of_day(now)
		out: dict[str, float] = {}
		missing: list[tuple[str, date]] = []
		for symbol in symbols:
			day = premarket_day(now, (days.get(symbol) or DayNumbers()).close_time)
			if day is None or (day == today and part == "pre"):
				continue
			kept = self._premarket.get(symbol)
			if kept is not None and kept[0] == day:
				out[symbol] = kept[1]
			else:
				missing.append((symbol, day))

		async def one(symbol: str, day: date) -> None:
			start, opens = premarket_span(day)
			async with self._days_gate.of(len(missing)):
				try:
					rows = await self._rows(symbol, "30m", start, opens - timedelta(seconds=1), 11)
				except Exception as exc:
					log.info("pre-market bars %s: %s", symbol, exc)
					return
			volume = premarket_from_bars(rows, day)
			self._premarket[symbol] = (day, volume)
			out[symbol] = volume

		if missing:
			await asyncio.gather(*(one(s, d) for s, d in missing))
		return out

	async def scan(self, code: str, filters: dict[str, float], rows: int = 50) -> list[str]:
		"""IB's market scanner (``ib_screener.scan_request``): the US stocks of scan ``code`` with ``filters``,
		best first; one request (the first list, then cancelled), SCANS_AT_ONCE at a time."""
		code, filters, rows = scan_request(code, filters, rows)
		async with self._scan_gate:
			found = await self.ibkr.scanner.scan(code, filters, rows=rows)
		out = [symbol_of(r.contract) for r in found if r.contract.sec_type == "STK"
			and r.contract.currency in ("USD", "")]
		return [s for s in dict.fromkeys(out) if SCAN_SYMBOL.match(s)]

	# -- news, symbol search ----------------------------------------------------------------

	async def get_news(self, symbols: list[str], limit: int, start: datetime | None,
			end: datetime | None = None) -> list[NewsItem]:
		"""Headlines of the account's IB news providers (Briefing.com, Dow Jones, ...): per symbol, or without
		symbols the providers' broad tapes. IB has no summary or link; the source is the provider's code. With
		``end`` (a replay's clock: "news_range"): up to then, straight from IB, not kept."""
		if end is not None:
			found = await self.ibkr.data.get_news(symbols, limit=limit, start=start, end=end)
			return [NewsItem(id=n.id, time=n.created_at, headline=n.headline, source=n.source, symbols=n.symbols)
				for n in found]
		return await self._news_through(symbols, limit, start, asyncio.get_running_loop().time())

	async def _news_through(self, symbols: list[str], limit: int, start: datetime | None, now: float) -> list[NewsItem]:
		"""``get_news`` through what is kept (in memory, per run): IB answers the same question in 1 to 10 s and
		sometimes not at all, and a client asks a symbol again whenever it is shown and every minute. Kept headlines
		that reach back to ``start``: within NEWS_FRESH they are the answer; later IB is asked only from shortly
		before the newest kept one on, and where IB fails the kept ones answer. Else: all of it from IB."""
		key = tuple(sorted({s.upper() for s in symbols if s}))
		kept = self._news_kept.get(key)
		covered = kept is not None and start is not None and kept.since is not None and kept.since <= start
		if covered and now - kept.at < NEWS_FRESH:
			return kept.answer(limit, start)
		if covered and kept.items:
			newest = max(n.time for n in kept.items.values())
			try:
				found = await self.ibkr.data.get_news(symbols, limit=limit, start=max(start, newest - NEWS_OVERLAP))
			except Exception as exc:
				log.warning("news %s: %s; the kept headlines instead", ",".join(key) or "market", exc or type(exc).__name__)
				return kept.answer(limit, start)
			if len(found) < limit:                # (as many as asked: there may be more in between, all again)
				kept.add(found, now)
				return kept.answer(limit, start)
		try:
			found = await self.ibkr.data.get_news(symbols, limit=limit, start=start)
		except Exception:
			if covered:
				return kept.answer(limit, start)
			raise
		if kept is None:
			if len(self._news_kept) >= NEWS_SYMBOLS:
				self._news_kept.pop(next(iter(self._news_kept)))
			kept = self._news_kept[key] = KeptNews()
		# everything from ``start`` on is known only when IB had fewer than asked for
		whole = start is not None and len(found) < limit
		kept.since = (start if kept.since is None else min(kept.since, start)) if whole else None
		if not whole:
			kept.items.clear()
		kept.add(found, now)
		return kept.answer(limit, start)

	async def search_symbols(self, query: str, limit: int) -> list[AssetData] | None:
		"""IB's US stocks and ETFs matching ``query``, one search at a time and SEARCH_GAP apart (IB's limit). None: a
		newer query came meanwhile, which is answered instead (PROTOCOL.md: the older gets no answer). Answers are
		kept: asking again costs no search."""
		q = query.strip().upper()
		if not q:
			return []
		found = self._searched.get(q)
		if found is None:
			self._search_n += 1
			n = self._search_n
			async with self._search_lock:
				if n != self._search_n:
					return None                      # typed on meanwhile: the newer one instead
				found = self._searched.get(q)
				if found is None:
					loop = asyncio.get_running_loop()
					wait = self._search_at + SEARCH_GAP - loop.time()
					if wait > 0:
						await asyncio.sleep(wait)
						if n != self._search_n:
							return None
					self._search_at = loop.time()
					found = us_stocks(await self.ibkr.contracts.search(q), q)
					if len(self._searched) >= SEARCH_KEEP:
						self._searched.pop(next(iter(self._searched)))
					self._searched[q] = found
		return found[:max(1, limit)]


class KeptNews:
	"""One question's headlines kept by ``IBMarket`` (a symbol's, or the whole market's)."""

	def __init__(self) -> None:
		self.items: dict[str, NewsItem] = {}
		self.since: datetime | None = None        # every headline from then on is kept (None: not known)
		self.at = 0.0                             # the loop's time IB was asked last

	def add(self, found: list, now: float) -> None:
		for n in found:
			self.items[n.id] = NewsItem(id=n.id, time=n.created_at, headline=n.headline, source=n.source, symbols=n.symbols)
		if len(self.items) > NEWS_ITEMS:
			newest = sorted(self.items.values(), key=lambda n: n.time, reverse=True)[:NEWS_ITEMS]
			self.items = {n.id: n for n in newest}
			self.since = None if self.since is None else max(self.since, newest[-1].time)
		self.at = now

	def answer(self, limit: int, start: datetime | None) -> list[NewsItem]:
		found = [n for n in self.items.values() if start is None or n.time >= start]
		return sorted(found, key=lambda n: n.time, reverse=True)[:limit]


def us_stocks(samples: list, query: str) -> list[AssetData]:
	"""IB's matches as the protocol's assets: US stocks and ETFs (STK in USD listed in the US; not London's ETFs in
	USD, EBS' tokens) only, once per symbol; the symbol typed first (its classes too: BRK -> BRK.A, BRK.B), then
	symbols starting with it (shorter first), then IB's order (names)."""
	seen: dict[str, AssetData] = {}
	for sample in samples:
		c = sample.contract
		if c.sec_type != "STK" or c.currency != "USD" or c.primary_exchange not in US_PRIMARY:
			continue
		symbol = symbol_of(c)
		if symbol not in seen:
			seen[symbol] = AssetData(symbol=symbol, name=sample.description, exchange=c.primary_exchange)
	found = list(seen.values())
	order = {a.symbol: i for i, a in enumerate(found)}
	return sorted(found, key=lambda a: (0 if a.symbol.split(".")[0] == query else 1 if a.symbol.startswith(query) else 2,
		len(a.symbol) if a.symbol.startswith(query) else 0, order[a.symbol]))


def _comparable(o: Order) -> dict:
	"""An Order without its update time: was there a change?"""
	return {f: getattr(o, f) for f in o.__struct_fields__ if f != "updated_at"}
