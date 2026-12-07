"""Streams with alpacio's handler interface, on the shared gateway connection.

* ``StockDataStream`` - Trade (tick-by-tick "AllLast"), Quote (market data line:
  bid / ask), Bar (minute bars built from IB's 5-second real-time bars, sent when
  the minute's last piece arrives), FormingBar (the minute so far, every 5 s).
* ``TradingStream``   - TradeUpdate for every order the connection hears about.

Market data handlers::

	stream.on(Bar, on_bar, symbols=["AAPL", "MSFT"])   # registers + subscribes
	@stream.on(Quote, symbols=["AAPL"])
	async def on_quote(q: Quote): ...

As with alpacio, ``symbols`` subscribes and filters; subscriptions are restored
after a reconnect. Limits are IB's: one market data line per quote symbol
(usually 100 lines), tick-by-tick trades for only a few symbols at once
(error 10190 when exceeded), real-time bars per market data line.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Iterable

from .connection import IBClient
from .contracts import Contracts
from .errors import CONNECTIVITY_RESTORED_DATA_LOST, IBKRError
from .handlers import Handler, HandlerHandle, HandlerRegistry, Predicate
from .market_data import ASK, ASK_SIZE, BID, BID_SIZE, DELAYED, LAST
from .models.ib import ErrorMsg, OpenOrder, OpenOrderEnd, RealTimeBar, TickByTickLast, TickPrice, TickSize
from .models.stream import (
	CHANNELS, Bar, Error, FormingBar, Quote, StreamConnected, StreamDisconnected, StreamReady, Trade, TradeUpdate,
)
from .orders import OrderTracker
from .protocol import Out


def _symbol_predicate(symbols: Iterable[str] | None) -> Predicate | None:
	if symbols is None:
		return None
	wanted = frozenset(symbols)
	if "*" in wanted:
		return None
	return lambda msg: msg.symbol in wanted


class _BaseStream:
	log_name: str | None = None

	def __init__(self, client: IBClient, logger: logging.Logger | None = None):
		self._client = client
		self._log = logger or logging.getLogger(f"ibkrio.{self.log_name or type(self).__name__}")
		self._handlers = HandlerRegistry(self._log)
		self._started = False
		self._ready = asyncio.Event()

	@property
	def url(self) -> str:
		return self._client.url

	# -- handlers (as alpacio's BaseStream) ------------------------------------

	def add_handler(self, msg_type: type, handler: Handler, *, predicate: Predicate | None = None,
			sequential: bool = False) -> HandlerHandle:
		return self._handlers.add(msg_type, handler, predicate=predicate, sequential=sequential)

	def remove_handler(self, handle: HandlerHandle) -> bool:
		return self._handlers.remove(handle)

	def on_connected(self, handler: Handler | None = None) -> Any:
		return self.on(StreamConnected, handler)

	def on_ready(self, handler: Handler | None = None) -> Any:
		return self.on(StreamReady, handler)

	def on_disconnected(self, handler: Handler | None = None) -> Any:
		return self.on(StreamDisconnected, handler)

	def on(self, msg_type: type, handler: Handler | None = None, *, sequential: bool = False,
			predicate: Predicate | None = None, **_: Any) -> Any:
		def register(func: Handler) -> Handler:
			self.add_handler(msg_type, func, predicate=predicate, sequential=sequential)
			return func
		return register if handler is None else register(handler)

	@property
	def is_ready(self) -> bool:
		return self._ready.is_set()

	async def wait_ready(self) -> None:
		await self._ready.wait()

	# -- lifecycle --------------------------------------------------------------

	async def start(self, timeout: float | None = None) -> None:
		"""Connect (if needed) and subscribe; returns when ready."""
		self._started = True
		self._client.add_listener(self._on_client_message)
		await asyncio.wait_for(self._client.connect(), timeout) if timeout else await self._client.connect()
		await self._activate()
		self._set_ready()

	async def stop(self) -> None:
		if not self._started:
			return
		self._started = False
		self._ready.clear()
		self._deactivate()
		self._client.remove_listener(self._on_client_message)
		await self._handlers.aclose()

	async def run(self) -> None:
		"""Start and run until cancelled."""
		await self.start()
		try:
			await asyncio.Event().wait()
		finally:
			await self.stop()

	async def drain(self) -> None:
		await self._handlers.drain()

	async def __aenter__(self):
		await self.start()
		return self

	async def __aexit__(self, *exc) -> None:
		await self.stop()

	def _set_ready(self) -> None:
		if not self._ready.is_set():
			self._ready.set()
			self._handlers.dispatch(StreamReady(url=self.url))

	def _on_client_message(self, msg: Any) -> None:
		cls = type(msg)
		if cls is StreamConnected:
			self._handlers.dispatch(msg)
			if self._started:
				asyncio.get_running_loop().create_task(self._reactivate())
		elif cls is StreamDisconnected:
			self._ready.clear()
			self._connection_lost()
			self._handlers.dispatch(msg)
		elif cls is ErrorMsg and msg.code == CONNECTIVITY_RESTORED_DATA_LOST and self._started:
			self._log.info("gateway lost market data subscriptions: subscribing again")
			self._deactivate()
			asyncio.get_running_loop().create_task(self._reactivate())

	async def _reactivate(self) -> None:
		try:
			await self._activate()
		except (ConnectionError, IBKRError) as exc:
			self._log.warning("subscribing again failed: %s", exc)
			return
		self._set_ready()

	# subclass hooks
	async def _activate(self) -> None:
		pass

	def _deactivate(self) -> None:
		pass

	def _connection_lost(self) -> None:
		pass


class _MinuteBuilder:
	"""Minute bar from 5-second real-time bars (labelled by their start)."""

	__slots__ = ("ts", "open", "high", "low", "close", "volume", "pv", "count", "partial")

	def __init__(self, ts: int, b: RealTimeBar):
		self.ts = ts
		self.partial = b.time != ts  # subscribed in the middle of the minute: no complete bar for it
		self.open, self.high, self.low, self.close = b.open, b.high, b.low, b.close
		self.volume = float(b.volume)
		self.pv = b.wap * self.volume
		self.count = b.count

	def add(self, b: RealTimeBar) -> None:
		self.high = max(self.high, b.high)
		self.low = min(self.low, b.low)
		self.close = b.close
		v = float(b.volume)
		self.volume += v
		self.pv += b.wap * v
		self.count += b.count

	def bar(self, cls: type, symbol: str):
		return cls(symbol=symbol, timestamp=datetime.fromtimestamp(self.ts, timezone.utc), open=self.open,
			high=self.high, low=self.low, close=self.close, volume=self.volume, trade_count=self.count,
			vwap=self.pv / self.volume if self.volume else None)


class _QuoteState:
	__slots__ = ("values",)

	def __init__(self):
		self.values: dict[int, float] = {}


class StockDataStream(_BaseStream):
	log_name = "stocks"              # logger ibkrio.stocks (as the IBKR attribute)

	def __init__(self, client: IBClient, contracts: Contracts, *, rth: bool = False, **kw):
		super().__init__(client, **kw)
		self._contracts = contracts
		self.rth = rth                                  # bars: regular trading hours only
		self._subs: dict[str, set[str]] = {"trades": set(), "quotes": set(), "bars": set()}
		self._active: dict[tuple[str, str], int] = {}   # (channel, symbol) -> request id
		self._delayed: set[str] = set()                   # symbols whose quotes come delayed (no live data for them)
		self._pending: set[asyncio.Task] = set()

	# -- handlers + subscriptions ------------------------------------------------

	def on(self, msg_type: type, handler: Handler | None = None, *, symbols: Iterable[str] | None = None,
			sequential: bool = False, predicate: Predicate | None = None) -> Any:
		"""Register ``handler`` for Trade, Quote, Bar, FormingBar (or a lifecycle event).

		``symbols`` subscribes them and filters delivery; ``["*"]`` = every subscribed symbol.
		"""
		symbols = None if symbols is None else ([symbols] if isinstance(symbols, str) else list(symbols))
		if predicate is None:
			predicate = _symbol_predicate(symbols)

		def register(func: Handler) -> Handler:
			self.add_handler(msg_type, func, predicate=predicate, sequential=sequential)
			if symbols and msg_type in CHANNELS:
				self.subscribe(msg_type, *[s for s in symbols if s != "*"])
			return func
		return register if handler is None else register(handler)

	@staticmethod
	def _channel(msg_type: type | str) -> str:
		if isinstance(msg_type, str):
			name = {"trades": "trades", "quotes": "quotes", "bars": "bars"}.get(msg_type)
		else:
			name = CHANNELS.get(msg_type)
		if name is None:
			raise ValueError(f"{getattr(msg_type, '__name__', msg_type)} is not a subscribable message")
		return name

	def subscribe(self, msg_type: type | str, *symbols: str) -> None:
		"""Add symbols to a channel, given as message type (Bar) or channel name ("bars")."""
		channel = self._channel(msg_type)
		new = [s for s in symbols if s not in self._subs[channel]]
		self._subs[channel].update(new)
		if new and self.is_ready:
			for s in new:
				self._spawn(self._open(channel, s))

	def unsubscribe(self, msg_type: type | str, *symbols: str) -> None:
		channel = self._channel(msg_type)
		for s in symbols:
			self._subs[channel].discard(s)
			self._close(channel, s)

	@property
	def subscriptions(self) -> dict[str, set[str]]:
		return {k: set(v) for k, v in self._subs.items()}

	def _spawn(self, coro) -> None:
		task = asyncio.get_running_loop().create_task(coro)
		self._pending.add(task)
		task.add_done_callback(self._pending.discard)

	# -- activation ------------------------------------------------------------------

	async def _activate(self) -> None:
		wanted = [(c, s) for c, symbols in self._subs.items() for s in symbols if (c, s) not in self._active]
		await asyncio.gather(*(self._open(c, s) for c, s in wanted))

	def _deactivate(self) -> None:
		for channel, symbol in list(self._active):
			self._close(channel, symbol)

	def _connection_lost(self) -> None:
		self._active.clear()  # the gateway forgot them; the client dropped the routes

	async def _open(self, channel: str, symbol: str) -> None:
		if (channel, symbol) in self._active:
			return
		try:
			contract = await self._contracts.contract(symbol)
		except IBKRError as exc:
			self._log.warning("%s: %s", symbol, exc)
			self._handlers.dispatch(Error(code=exc.code, msg=exc.message, symbol=symbol))
			return
		client = self._client
		if (channel, symbol) in self._active or symbol not in self._subs[channel] or not client.is_ready:
			return
		req_id = client.next_req_id()
		self._active[(channel, symbol)] = req_id
		on_error = self._error_handler(channel, symbol)
		if channel == "quotes":
			state = _QuoteState()
			client.subscribe(req_id, lambda m: self._on_tick(symbol, state, m), on_error)
			# market data type "delayed" (3) = live where subscribed, else delayed. Asked for at once, TWS hangs on
			# some symbols (SPY: partly subscribed, no bid / ask): it sends nothing and then answers no further
			# quote request of the connection. So live first, and delayed only for a symbol IB says has no live
			# data (10089 / 354: _error_handler opens it again)
			if client.market_data_type == 3:
				client.send(Out.REQ_MARKET_DATA_TYPE, 1, 3 if symbol in self._delayed else 1)
			client.send(Out.REQ_MKT_DATA, 11, req_id, *contract.wire(), False, "", False, False, "")
		elif channel == "trades":
			client.subscribe(req_id, lambda m: self._on_trade(symbol, m), on_error)
			client.send(Out.REQ_TICK_BY_TICK_DATA, req_id, *contract.wire(), "AllLast", 0, False)
		else:
			builder: list[_MinuteBuilder | None] = [None]
			client.subscribe(req_id, lambda m: self._on_rt_bar(symbol, builder, m), on_error)
			what = "AGGTRADES" if contract.sec_type == "CRYPTO" else "TRADES"    # crypto: as its history
			client.send(Out.REQ_REAL_TIME_BARS, 3, req_id, *contract.wire(), 5, what, self.rth, "")
		self._log.debug("subscribed %s %s (request %d)", channel, symbol, req_id)

	def _close(self, channel: str, symbol: str) -> None:
		req_id = self._active.pop((channel, symbol), None)
		if req_id is None:
			return
		client = self._client
		client.unsubscribe(req_id)
		if not client.is_ready:
			return
		if channel == "quotes":
			client.send(Out.CANCEL_MKT_DATA, 2, req_id)
		elif channel == "trades":
			client.send(Out.CANCEL_TICK_BY_TICK_DATA, req_id)
		else:
			client.send(Out.CANCEL_REAL_TIME_BARS, 1, req_id)

	def _error_handler(self, channel: str, symbol: str):
		def on_error(err: ErrorMsg) -> None:
			# delayed data instead (IB Gateway 10167, TWS 2186) / part of the data not subscribed: keep going
			if err.code in (10167, 2186, 10090, 10091):
				self._log.info("%s %s: %s (%d)", channel, symbol, err.message, err.code)
				return
			if (channel == "quotes" and err.code in (10089, 354) and self._client.market_data_type == 3
					and symbol not in self._delayed and self._active.get((channel, symbol)) == err.req_id):
				self._log.info("quotes %s: no live data, delayed instead (%d)", symbol, err.code)
				self._delayed.add(symbol)                 # live first was refused: delayed (see _open)
				self._active.pop((channel, symbol), None)
				self._client.unsubscribe(err.req_id)
				self._spawn(self._open(channel, symbol))
				return
			self._log.warning("%s %s: %s (%d)", channel, symbol, err.message, err.code)
			if err.code != 2108 and self._active.get((channel, symbol)) == err.req_id:
				self._active.pop((channel, symbol), None)  # the gateway dropped the request
				self._client.unsubscribe(err.req_id)
			self._handlers.dispatch(Error(code=err.code, msg=err.message, symbol=symbol))
		return on_error

	# -- data ----------------------------------------------------------------------------

	def _on_tick(self, symbol: str, state: _QuoteState, msg: Any) -> None:
		cls = type(msg)
		values = state.values
		if cls is TickPrice:
			t = DELAYED.get(msg.tick_type, msg.tick_type)
			if t == LAST:
				if msg.price <= 0 or values.get(LAST) == msg.price:
					return
				values[LAST] = msg.price
				if BID in values and ASK in values:        # bid / ask known: the last trade changes no quote
					return
			elif t not in (BID, ASK):
				return
			else:
				values[t] = msg.price
				if msg.size is not None:
					values[BID_SIZE if t == BID else ASK_SIZE] = float(msg.size)
		elif cls is TickSize:
			t = DELAYED.get(msg.tick_type, msg.tick_type)
			if t not in (BID_SIZE, ASK_SIZE) or msg.size is None:
				return
			if values.get(t) == float(msg.size):
				return
			values[t] = float(msg.size)
		else:
			return
		if BID in values and ASK in values:
			self._handlers.dispatch(Quote(symbol=symbol, timestamp=datetime.now(timezone.utc),
				bid_price=values[BID], bid_size=values.get(BID_SIZE, 0.0),
				ask_price=values[ASK], ask_size=values.get(ASK_SIZE, 0.0)))
		elif LAST in values:                              # no bid / ask for the account (only trades): the last price
			self._handlers.dispatch(Quote(symbol=symbol, timestamp=datetime.now(timezone.utc),
				bid_price=values[LAST], bid_size=0.0, ask_price=values[LAST], ask_size=0.0))

	def _on_trade(self, symbol: str, msg: Any) -> None:
		if type(msg) is not TickByTickLast:
			return
		self._handlers.dispatch(Trade(symbol=symbol, timestamp=datetime.fromtimestamp(msg.time, timezone.utc),
			price=msg.price, size=float(msg.size), exchange=msg.exchange or None,
			conditions=[c for c in msg.special_conditions.split() if c]))

	def _on_rt_bar(self, symbol: str, builder: list, msg: Any) -> None:
		if type(msg) is not RealTimeBar:
			return
		minute = msg.time - msg.time % 60
		current: _MinuteBuilder | None = builder[0]
		if current is not None and current.ts != minute:
			if not current.partial:  # its last piece never came
				self._handlers.dispatch(current.bar(Bar, symbol))
			current = None
		if current is None:
			current = builder[0] = _MinuteBuilder(minute, msg)
		else:
			current.add(msg)
		if self._handlers.has(FormingBar):
			self._handlers.dispatch(current.bar(FormingBar, symbol))
		if msg.time % 60 == 55:  # the minute's last 5-second piece
			if not current.partial:
				self._handlers.dispatch(current.bar(Bar, symbol))
			builder[0] = None


class TradingStream(_BaseStream):
	"""Order updates (TradeUpdate) for the account: own orders live, others' when the gateway reports them."""
	log_name = "orders"              # logger ibkrio.orders (as the IBKR attribute)

	def __init__(self, client: IBClient, tracker: OrderTracker, **kw):
		super().__init__(client, **kw)
		self._tracker = tracker
		tracker.add_listener(self._handlers.dispatch)

	def on_trade_update(self, handler: Handler | None = None, *, events: Iterable[str] | None = None,
			symbols: Iterable[str] | None = None, sequential: bool = True) -> Any:
		"""Register a TradeUpdate handler, optionally filtered by event and / or symbol (as alpacio)."""
		ev = None if events is None else frozenset([events] if isinstance(events, str) else events)
		sy = None if symbols is None else frozenset([symbols] if isinstance(symbols, str) else symbols)

		def predicate(u: TradeUpdate) -> bool:
			return (ev is None or u.event in ev) and (sy is None or u.order.symbol in sy)

		return self.on(TradeUpdate, handler, sequential=sequential,
			predicate=None if ev is None and sy is None else predicate)

	async def _activate(self) -> None:
		client = self._client
		if client.client_id == 0:
			client.send(Out.REQ_AUTO_OPEN_ORDERS, 1, True)  # also orders placed in TWS
		# current state of all open orders: changes since a reconnect arrive as updates
		await client.collect_global((Out.REQ_ALL_OPEN_ORDERS, 1), OpenOrder, OpenOrderEnd)

