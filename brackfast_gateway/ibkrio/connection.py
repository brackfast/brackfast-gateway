"""One TWS API socket connection: handshake, request ids, routing, pacing, reconnect.

Everything in ibkrio shares one ``IBClient`` (one gateway connection per
``IBKR``). Requests are coroutines that send a message and collect the answers
(``collect`` by request id, ``collect_global`` for answers without one);
subscriptions (``subscribe``) get every message of their request id until
cancelled. Listeners (``add_listener``) see every decoded message, e.g. the
order tracker or the streams, plus the lifecycle events ``StreamConnected`` /
``StreamDisconnected``.

The client connects on the first request (or ``connect()``) and reconnects with
backoff when the gateway goes away (it restarts once a day).
"""
from __future__ import annotations

import asyncio
import itertools
import re
import logging
from collections import deque
from typing import Any, Callable, Iterable

from . import protocol
from .config import is_paper_account, mask_account
from .decoder import Decoder
from .errors import (
	CONNECTIVITY_LOST, CONNECTIVITY_RESTORED, CONNECTIVITY_RESTORED_DATA_LOST, INFO_CODES, WARNING_CODES,
	IBKRError, StreamError,
)
from .models.ib import ErrorMsg, ManagedAccounts, NextValidId
from .models.stream import StreamConnected, StreamDisconnected
from .protocol import Out

Listener = Callable[[Any], None]

# Request ids live in their own range: IB reports errors by "id", which is a request id or an order id.
_FIRST_REQ_ID = 50_000_000
# Errors that end a connection attempt (326: client id in use, 50x: socket problems).
PAPER_NOTICE = 10141              # "Paper trading disclaimer must first be accepted for API connection": IB Gateway's
                                  # notice after a paper login, not clicked yet; it drops the connection (2026-12-16)
_CONNECT_ERRORS = frozenset({326, 502, 503, 504, 507, PAPER_NOTICE})
SCANNER_ERROR = 162                # IB's market scanner (an unknown scan code; a cancel confirmed)
_REQUEST_REFUSED = 321


class NotRunning(ConnectionError):
	"""Nothing answers at the host and port: IB Gateway / TWS is not started (or listens on another port)."""


class _Pending:
	"""Collects the answers of one request until its end message (or the first answer when ``single``)."""

	__slots__ = ("item_types", "end_types", "items", "future", "single")

	def __init__(self, item_types: tuple[type, ...], end_types: tuple[type, ...], single: bool = False):
		self.item_types = item_types
		self.end_types = end_types
		self.items: list[Any] = []
		self.future: asyncio.Future = asyncio.get_running_loop().create_future()
		self.single = single

	def feed(self, msg: Any) -> bool:
		"""True when the request is complete."""
		if isinstance(msg, self.item_types):
			self.items.append(msg)
			if self.single:
				self.done()
				return True
		if isinstance(msg, self.end_types):
			if not self.item_types:
				self.items.append(msg)
			self.done()
			return True
		return False

	def done(self) -> None:
		if not self.future.done():
			self.future.set_result(self.items)

	def fail(self, exc: BaseException) -> None:
		if not self.future.done():
			self.future.set_exception(exc)


class _Subscription:
	__slots__ = ("callback", "on_error")

	def __init__(self, callback: Listener, on_error: Callable[[ErrorMsg], None] | None):
		self.callback = callback
		self.on_error = on_error


class IBClient:
	log_name = "client"              # logger ibkrio.client

	def __init__(
		self,
		host: str = "127.0.0.1",
		port: int = 4002,
		client_id: int = 1,
		*,
		environment: str | None = None,
		account: str | None = None,
		market_data_type: int = 1,
		timeout: float = 10.0,
		reconnect: bool = True,
		min_backoff: float = 1.0,
		max_backoff: float = 30.0,
		max_requests_per_second: int = 45,
		logger: logging.Logger | None = None,
	):
		self.host = host
		self.port = port
		self.client_id = client_id
		self.environment = environment
		self.timeout = timeout
		self.market_data_type = market_data_type
		self._wanted_account = account
		self._reconnect = reconnect
		self._min_backoff = min_backoff
		self._max_backoff = max_backoff
		self._max_rate = max_requests_per_second
		self._log = logger or logging.getLogger(f"ibkrio.{self.log_name}")

		self.server_version = 0
		self.connection_time = ""
		self.accounts: list[str] = []
		self.account: str = ""                 # the account orders go to
		self._decoder = Decoder()
		self._reader: asyncio.StreamReader | None = None
		self._writer: asyncio.StreamWriter | None = None
		self._read_task: asyncio.Task | None = None
		self._reconnect_task: asyncio.Task | None = None
		self._connect_lock: asyncio.Lock | None = None
		self._api_ready: asyncio.Future | None = None
		self._ready = False
		self._closing = False
		self._next_order_id = 0
		self._req_ids = itertools.count(_FIRST_REQ_ID)

		self._pending: dict[int, _Pending] = {}
		self._global: dict[type, _Pending] = {}        # item / end type -> pending request without req id
		self._global_locks: dict[int, asyncio.Lock] = {}
		self._global_by_msg: dict[int, _Pending] = {}       # outgoing message id -> its pending request
		self._subs: dict[int, _Subscription] = {}
		self._listeners: list[Listener] = []

		self._sent: deque[float] = deque()
		self._queue: deque[bytes] = deque()
		self._flush_handle: asyncio.TimerHandle | None = None

	@property
	def url(self) -> str:
		return f"ib://{self.host}:{self.port}/{self.client_id}"

	@property
	def is_ready(self) -> bool:
		return self._ready

	def __repr__(self) -> str:
		state = "ready" if self._ready else "not connected"
		return f"IBClient({self.url}, {state}, server {self.server_version or '-'}, account {self.account or '-'})"

	# -- listeners ------------------------------------------------------------

	def add_listener(self, listener: Listener) -> None:
		if listener not in self._listeners:
			self._listeners = [*self._listeners, listener]

	def remove_listener(self, listener: Listener) -> None:
		self._listeners = [l for l in self._listeners if l is not listener]

	def _notify(self, msg: Any) -> None:
		for listener in self._listeners:
			try:
				listener(msg)
			except Exception:
				self._log.exception("listener %r failed for %s", listener, type(msg).__name__)

	# -- connection ------------------------------------------------------------

	async def connect(self) -> None:
		"""Connect (if not yet connected) and wait until the API is ready."""
		if self._ready:
			return
		if self._connect_lock is None:
			self._connect_lock = asyncio.Lock()
		async with self._connect_lock:
			if self._ready:
				return
			self._closing = False
			await self._connect_once()

	ensure_connected = connect

	async def _connect_once(self) -> None:
		loop = asyncio.get_running_loop()
		quiet_resets(loop)
		self._log.info("connecting to %s:%d as client %d", self.host, self.port, self.client_id)
		try:
			self._reader, self._writer = await asyncio.wait_for(
				asyncio.open_connection(self.host, self.port), self.timeout)
		except (OSError, asyncio.TimeoutError) as exc:
			# short: the apps show it in a chart or a list (2026-12-18); the details go to the log only
			self._log.info("no answer at %s:%d: %r", self.host, self.port, exc)
			raise NotRunning("IB Gateway / TWS not running") from exc
		self._api_ready = loop.create_future()
		self.server_version = 0
		self._writer.write(protocol.handshake())
		self._read_task = loop.create_task(self._read_loop(self._reader), name=f"ibkrio-read-{self.client_id}")
		try:
			await asyncio.wait_for(asyncio.shield(self._api_ready), self.timeout)
		except asyncio.TimeoutError:
			self._drop_connection()
			raise ConnectionError(f"no API answer from {self.host}:{self.port} (client id {self.client_id} in use? "
				"API enabled in the gateway's settings?)") from None
		except BaseException:
			self._drop_connection()
			raise
		self._ready = True
		self._log.info("connected to %s:%d (server version %d), accounts %s, orders to %s",
			self.host, self.port, self.server_version, ",".join(map(mask_account, self.accounts)), mask_account(self.account))
		if self.market_data_type != 1:
			self.send(Out.REQ_MARKET_DATA_TYPE, 1, self.market_data_type)
		self._notify(StreamConnected(url=self.url))

	def _on_handshake(self, fields: list[str]) -> None:
		self.server_version = int(fields[0])
		self.connection_time = fields[1] if len(fields) > 1 else ""
		self._decoder.server_version = self.server_version
		if self.server_version < protocol.MIN_CLIENT_VERSION:
			self._fail_connect(ConnectionError(f"server version {self.server_version} too old"))
			return
		self._write(protocol.encode((Out.START_API, 2, self.client_id, "")))

	def _check_accounts(self, accounts: list[str]) -> None:
		self.accounts = accounts
		if self.environment is not None:
			wrong = [a for a in accounts if is_paper_account(a) != (self.environment == "paper")]
			if wrong:
				self._fail_connect(StreamError(None, f"configured for {self.environment}, but the gateway "
					f"is logged in to {','.join(accounts)}"), fatal=True)
				return
		if self._wanted_account:
			if self._wanted_account not in accounts:
				self._fail_connect(StreamError(None, f"account {self._wanted_account} not managed by this gateway "
					f"({','.join(accounts)})"), fatal=True)
				return
			self.account = self._wanted_account
		else:
			self.account = accounts[0] if accounts else ""

	def _fail_connect(self, exc: BaseException, fatal: bool = False) -> None:
		if fatal:
			self._reconnect = False
		if self._api_ready is not None and not self._api_ready.done():
			self._api_ready.set_exception(exc)
		else:
			self._log.error("%s", exc)
			self._drop_connection()

	def _maybe_ready(self) -> None:
		if self._api_ready is not None and not self._api_ready.done() and self._next_order_id and self.accounts:
			self._api_ready.set_result(None)

	async def _read_loop(self, reader: asyncio.StreamReader) -> None:
		try:
			while True:
				header = await reader.readexactly(4)
				size = int.from_bytes(header, "big")
				payload = await reader.readexactly(size)
				fields = payload.decode(errors="backslashreplace").split("\0")
				fields.pop()  # after the last NUL
				if not self.server_version:
					self._on_handshake(fields)
					continue
				self._on_fields(fields)
		except (asyncio.IncompleteReadError, ConnectionError, OSError) as exc:
			if not self._closing:
				self._log.warning("connection to %s:%d lost: %r", self.host, self.port, exc)
		except asyncio.CancelledError:
			raise
		except Exception:
			self._log.exception("read loop failed")
		finally:
			if self._reader is reader:
				self._connection_gone()

	def _on_fields(self, fields: list[str]) -> None:
		try:
			msg = self._decoder.decode(fields)
		except Exception:
			# the message type and size only: its fields can hold account numbers and values (the log is passed on)
			self._log.exception("cannot decode message %s (%d fields)", fields[0] if fields else "?", len(fields))
			return
		if msg is None:
			if self._log.isEnabledFor(logging.DEBUG):
				self._log.debug("unhandled message %s", ",".join(fields)[:200])
			return
		try:
			self._dispatch(msg)
		except Exception:
			self._log.exception("handling %s failed", type(msg).__name__)

	def _connection_gone(self) -> None:
		was_ready = self._ready
		self._ready = False
		self._drop_connection()
		exc = ConnectionError("gateway connection lost")
		for pending in self._pending.values():
			pending.fail(exc)
		for pending in set(self._global.values()):
			pending.fail(exc)
		self._pending.clear()
		self._global.clear()
		self._global_by_msg.clear()
		self._subs.clear()
		if self._api_ready is not None and not self._api_ready.done():
			self._api_ready.set_exception(exc)
		if was_ready:
			self._notify(StreamDisconnected(url=self.url))
			if self._reconnect and not self._closing:
				self._reconnect_task = asyncio.get_running_loop().create_task(self._reconnect_loop())

	def _drop_connection(self) -> None:
		if self._writer is not None:
			self._writer.close()
		self._reader = self._writer = None
		self._queue.clear()
		if self._flush_handle is not None:
			self._flush_handle.cancel()
			self._flush_handle = None
		task, self._read_task = self._read_task, None
		if task is not None and task is not asyncio.current_task():
			task.cancel()

	async def _reconnect_loop(self) -> None:
		delay = self._min_backoff
		while not self._closing and not self._ready:
			await asyncio.sleep(delay)
			try:
				await self.connect()
			except StreamError as exc:
				self._log.error("not reconnecting: %s", exc)
				return
			except ConnectionError as exc:
				self._log.info("reconnect failed (%s), next try in %.0f s", exc, min(delay * 2, self._max_backoff))
				delay = min(delay * 2, self._max_backoff)

	async def close(self) -> None:
		self._closing = True
		if self._reconnect_task is not None:
			self._reconnect_task.cancel()
			self._reconnect_task = None
		task = self._read_task
		was_ready = self._ready
		self._ready = False
		self._drop_connection()
		if task is not None:
			try:
				await task
			except (asyncio.CancelledError, Exception):
				pass
		if was_ready:
			self._connection_gone_quietly()

	def _connection_gone_quietly(self) -> None:
		exc = ConnectionError("client closed")
		for pending in [*self._pending.values(), *self._global.values()]:
			pending.fail(exc)
		self._pending.clear()
		self._global.clear()
		self._global_by_msg.clear()
		self._subs.clear()
		self._notify(StreamDisconnected(url=self.url))

	# -- sending -----------------------------------------------------------------

	def send(self, *fields: Any) -> None:
		"""Send one message (paced to ``max_requests_per_second``)."""
		if self._writer is None:
			raise ConnectionError("not connected to the gateway")
		if self._log.isEnabledFor(logging.DEBUG):
			self._log.debug(">>> %s", ",".join(protocol._field(f) for f in fields)[:300])
		self._queue.append(protocol.encode(fields))
		self._flush()

	def _write(self, data: bytes) -> None:
		if self._writer is not None:
			self._writer.write(data)

	def _flush(self) -> None:
		self._flush_handle = None
		loop = asyncio.get_running_loop()
		now = loop.time()
		sent = self._sent
		while sent and now - sent[0] >= 1.0:
			sent.popleft()
		while self._queue and len(sent) < self._max_rate:
			self._write(self._queue.popleft())
			sent.append(now)
		if self._queue and self._flush_handle is None:
			self._flush_handle = loop.call_at(sent[0] + 1.0, self._flush)

	def next_req_id(self) -> int:
		return next(self._req_ids)

	def skip_order_ids(self, n: int) -> None:
		"""IB called an order id a duplicate: the next ones further up (its nextValidId was too low)."""
		self._next_order_id += n

	def next_order_id(self) -> int:
		if not self._next_order_id:
			raise ConnectionError("not connected to the gateway")
		order_id = self._next_order_id
		self._next_order_id += 1
		return order_id

	# -- requests ------------------------------------------------------------------

	async def collect(self, send: Callable[[int], None], item: type | tuple[type, ...] = (),
			end: type | tuple[type, ...] = (), *, single: bool = False, timeout: float | None = None) -> list[Any]:
		"""Send a request with a new request id (``send(req_id)``) and collect its answers."""
		await self.connect()
		req_id = self.next_req_id()
		pending = _Pending(_types(item), _types(end), single)
		self._pending[req_id] = pending
		try:
			send(req_id)
			return await asyncio.wait_for(pending.future, timeout or self.timeout)
		except asyncio.TimeoutError:
			raise TimeoutError(f"no answer to request {req_id} within {timeout or self.timeout:g} s") from None
		finally:
			self._pending.pop(req_id, None)

	async def collect_global(self, fields: tuple, item: type | tuple[type, ...] = (),
			end: type | tuple[type, ...] = (), *, timeout: float | None = None) -> list[Any]:
		"""Like ``collect`` for requests without a request id (positions, open orders): one at a time per message id."""
		await self.connect()
		msg_id = fields[0]
		lock = self._global_locks.setdefault(msg_id, asyncio.Lock())
		async with lock:
			pending = _Pending(_types(item), _types(end))
			types = (*pending.item_types, *pending.end_types)
			for t in types:
				self._global[t] = pending
			self._global_by_msg[msg_id] = pending
			try:
				self.send(*fields)
				return await asyncio.wait_for(pending.future, timeout or self.timeout)
			except asyncio.TimeoutError:
				raise TimeoutError(f"no answer to request type {msg_id} within {timeout or self.timeout:g} s") from None
			finally:
				for t in types:
					if self._global.get(t) is pending:
						del self._global[t]
				if self._global_by_msg.get(msg_id) is pending:
					del self._global_by_msg[msg_id]

	def subscribe(self, req_id: int, callback: Listener, on_error: Callable[[ErrorMsg], None] | None = None) -> None:
		"""Route every message with ``req_id`` to ``callback`` (send the request yourself after this)."""
		self._subs[req_id] = _Subscription(callback, on_error)

	def unsubscribe(self, req_id: int) -> None:
		self._subs.pop(req_id, None)

	# -- dispatch ------------------------------------------------------------------

	def _dispatch(self, msg: Any) -> None:
		cls = type(msg)
		if cls is ErrorMsg:
			self._on_error(msg)
		elif cls is NextValidId:
			self._next_order_id = max(self._next_order_id, msg.order_id)
			self._maybe_ready()
		elif cls is ManagedAccounts:
			self._check_accounts(msg.accounts)
			self._maybe_ready()
		else:
			req_id = getattr(msg, "req_id", None)
			if req_id is not None:
				pending = self._pending.get(req_id)
				if pending is not None:
					pending.feed(msg)
				else:
					sub = self._subs.get(req_id)
					if sub is not None:
						try:
							sub.callback(msg)
						except Exception:
							self._log.exception("subscription %d failed for %s", req_id, cls.__name__)
			else:
				pending = self._global.get(cls)
				if pending is not None:
					pending.feed(msg)
		self._notify(msg)

	def _on_error(self, err: ErrorMsg) -> None:
		code = err.code
		if code in INFO_CODES:
			self._log.info("%s (%d)", err.message, code)
			return
		if code == SCANNER_ERROR and "subscription cancelled" in err.message:   # (IB confirms a scan's cancel)
			self._log.debug("%s (%d, id %d)", err.message, code, err.req_id)
			return
		if code in _CONNECT_ERRORS and self._api_ready is not None and not self._api_ready.done():
			self._fail_connect(IBKRError(code, err.message, err.req_id))
			return
		if code == CONNECTIVITY_LOST:
			self._log.warning("gateway lost its connection to IB: %s", err.message)
		elif code in (CONNECTIVITY_RESTORED, CONNECTIVITY_RESTORED_DATA_LOST):
			self._log.info("gateway connection to IB restored: %s", err.message)
		if err.req_id == -1 and code == _REQUEST_REFUSED:
			# "Error validating request.-'ReqCompletedOrders(99)' : cause - ...": a request without id
			m = re.search(r"\((\d+)\)", err.message)
			global_pending = self._global_by_msg.get(int(m.group(1))) if m else None
			if global_pending is not None:
				global_pending.fail(IBKRError(code, err.message, err.req_id, err.advanced))
		pending = self._pending.get(err.req_id)
		if pending is not None and code not in WARNING_CODES:
			pending.fail(IBKRError(code, err.message, err.req_id, err.advanced))
		elif (sub := self._subs.get(err.req_id)) is not None and sub.on_error is not None:
			try:
				sub.on_error(err)
			except Exception:
				self._log.exception("error handler of subscription %d failed", err.req_id)
		elif err.req_id < 0 or err.req_id >= _FIRST_REQ_ID:
			if code not in (CONNECTIVITY_LOST, CONNECTIVITY_RESTORED, CONNECTIVITY_RESTORED_DATA_LOST):
				self._log.warning("%s (%d, id %d)", err.message, code, err.req_id)
		# order errors (id = order id): the listeners (order tracker) get them via _dispatch and log them


def quiet_resets(loop: asyncio.AbstractEventLoop) -> None:
	"""Windows' event loop logs a connection the other side reset while closing as an ERROR with a traceback
	("_call_connection_lost", WinError 10054; 2026-12-16, IB Gateway dropping each connection before its paper
	notice was clicked): harmless, the connection is gone either way. Those are dropped; the rest as before.
	Installed once per loop, and only where no other handler is."""
	if loop.get_exception_handler() is not None:
		return

	def handler(loop: asyncio.AbstractEventLoop, context: dict) -> None:
		exc = context.get("exception")
		if isinstance(exc, ConnectionResetError) and "_call_connection_lost" in str(context.get("handle", "")):
			return
		loop.default_exception_handler(context)

	loop.set_exception_handler(handler)


def _types(value: type | tuple[type, ...] | Iterable[type]) -> tuple[type, ...]:
	if isinstance(value, type):
		return (value,)
	return tuple(value)
