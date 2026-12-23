"""GatewayCore: the websocket server, the clients' commands and the account state.

Clients connect to ws://host:port/, send Hello, get Welcome and the current state (Status,
Account, Positions, Orders), then every change. Commands are checked here before they reach
the broker (Alpaca, Interactive Brokers, or the simulated account); each one is answered with a Reply. See PROTOCOL.md.
"""
from __future__ import annotations

import asyncio
import logging
import re
from collections import deque
from datetime import datetime, timezone
from typing import Any

import aiohttp
import msgspec
from aiohttp import web

from .. import __version__
from ..alpaca import Alpaca
from ..protocol import (
	BARS_MANY, FINAL, Fill, NEWS_MAX, PROTOCOL_VERSION, Account, Assets, BarsMany, CancelAll, CancelOrder, ClosePosition, Earnings, Event, FlattenAll,
	GetAssets, GetBars, GetBarsMany, GetEarnings, GetNews, GetScan, GetSnapshots, Hello, Message, News, Order, Position, ReplaceOrder, Reply, Scan, SearchSymbols, Snapshots, Status,
	SubmitBracket, SubmitOco, SubmitOrder, Subscribe, Symbols, Unsubscribe, Welcome, decode_client, encode,
	extended_hours_problem,
)
from ..search import AssetSearch
from . import settings as settings_mod
from .barcache import BarCache
from .broker import AlpacaBroker, Broker
from .market import MarketRelay
from .sim import SimBroker, Simulation

SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.]{0,9}$")
ID_RE = re.compile(r"^[A-Za-z0-9_\-:.]{1,48}$")
HELLO_TIMEOUT = 5.0
START_WAIT = 15.0          # s a client waits for its Welcome while the gateway starts (under the heartbeat's 30 s)
MAX_OUTBOX = 20_000                     # queued messages; a client this far behind is disconnected
UI_CLIENT = "gateway-ui"
FILLS_KEPT = 1000                       # the day's fills kept for clients connecting later (their charts' markers)


def _now() -> datetime:
	return datetime.now(timezone.utc)


def round_price(price: float | None) -> float | None:
	"""A valid US stock tick: $0.01 from $1, $0.0001 below."""
	if price is None:
		return None
	return round(price, 2) if price >= 1.0 else round(price, 4)


class Client:
	"""One websocket connection. Messages go out in order through the outbox."""

	def __init__(self, ws: web.WebSocketResponse, name: str, peer: str) -> None:
		self.ws = ws
		self.name = name
		self.peer = peer
		self.quotes: set[str] = set()
		self.bars: set[str] = set()
		self.outbox: asyncio.Queue[bytes] = asyncio.Queue()
		self.writer: asyncio.Task | None = None
		self.connected_at = _now()

	def send_raw(self, data: bytes) -> None:
		if self.outbox.qsize() >= MAX_OUTBOX:
			if self.writer is not None and not self.writer.done():
				self.writer.cancel()     # too slow: dropped, the reader loop ends with the socket
				asyncio.get_running_loop().create_task(self.ws.close(code=aiohttp.WSCloseCode.TRY_AGAIN_LATER,
					message=b"too slow"))
			return
		self.outbox.put_nowait(data)

	def send(self, msg: Message) -> None:
		self.send_raw(encode(msg))

	async def write(self) -> None:
		while True:
			data = await self.outbox.get()
			await self.ws.send_bytes(data)


class Snapshot:
	"""What the window shows, rebuilt on the event loop (``GatewayCore.snapshot``)."""

	def __init__(self, core: GatewayCore) -> None:
		self.environment = core.environment         # of Alpaca's keys; the account may be simulated all the same
		self.provider = core.market.provider        # where the market data comes from: "Alpaca"
		self.simulated = core.simulated
		self.address = f"ws://{core.host}:{core.port}/"
		self.status = core.status
		self.account = core.account
		self.rest_ok = core.rest_ok
		self.feed = core.market.feed
		self.market_symbols = core.market.symbols
		cache = core.market.cache                   # the Bar Cache tab: (data source, bytes, this gateway's source)
		self.bar_cache_on = cache is not None and cache.enabled
		self.bar_cache_folder = str(cache.folder) if cache is not None else ""
		self.bar_caches = [(s, cache.size(s), s == core.market.source) for s in cache.sources()] if cache is not None else []
		# the Cache tab's other sources (asked for 2026-12-04): what was read from SEC EDGAR, kept on disk, and the
		# assets' kinds from Nasdaq Trader's directory, in memory
		sectors = getattr(core.market, "sectors", None)
		# (and how far the reports' texts are read: results only, 2026-12-05)
		self.sec = ((len(sectors.companies), sectors.report_count(), sectors.file_size(), sectors.busy,
			str(sectors.file or ""), sectors.texts(), sectors.texts_text()) if sectors is not None and sectors.enabled
			else None)
		assets = getattr(core.market, "_assets", None)
		self.directory = ((len(assets[1]), sum(1 for a in assets[1] if a.kind), assets[0])
			if assets is not None else None)
		self.clients = [(c.name, c.peer, c.connected_at, len(c.quotes | c.bars)) for c in core.clients]
		self.positions = sorted(core.positions.values(), key=lambda p: p.symbol)
		self.orders = sorted(core.broker.orders.values(), key=lambda o: o.created_at or _now(), reverse=True)
		self.events = list(core.events)


class GatewayCore:
	def __init__(self, alpaca: Alpaca | None = None, *, host: str = "127.0.0.1", port: int = 4102,
			refresh: float = 5.0, order_poll: float = 1.0, quote_interval: float = 0.1, bar_interval: float = 0.25,
			simulation: Simulation | None = None, bar_cache: BarCache | None = None, market: Any = None,
			sectors: Any = None, broker: Any = None, log: logging.Logger | None = None, allowed: list | None = None) -> None:
		"""``alpaca``: the account and the market data at Alpaca. ``market`` instead: another data source (an object
		with ``MarketRelay``'s methods: a market data source of its own); without ``broker`` it has no account, so the
		account is simulated. ``broker`` with ``market``: a broker of its own (``broker.Broker``, as ib.IBBroker with
		ib.IBMarket); the core sets its callbacks (on_order, on_fill, on_state, and on_event / on_account where it has
		them). ``allowed``: who may connect besides this computer (settings.allowed: local only with exceptions);
		None: anyone who reaches the port."""
		if (alpaca is None) == (market is None):
			raise ValueError("either alpaca or market")
		if broker is not None and (market is None or simulation is not None):
			raise ValueError("a broker comes with its market, without simulation")
		self.alpaca = alpaca
		self.host = host
		self.port = port
		self.allowed = allowed
		self.refresh = refresh
		self.order_poll = order_poll
		self.log = log or logging.getLogger("brackfast_gateway.gateway")
		self.status = Status(state="starting")
		self.account: Account | None = None
		self.rest_ok = False                     # the last account / positions request worked
		self.positions: dict[str, Position] = {}
		self.fills: list[Fill] = []                # the day's fills: each client gets them when it connects (markers)
		self.events: deque[Event] = deque(maxlen=2000)
		self.clients: list[Client] = []
		if market is None:
			market = MarketRelay(alpaca, publish=self._publish_market, quote_interval=quote_interval,
				bar_interval=bar_interval, cache=bar_cache, sectors=sectors)
		else:
			market.publish = self._publish_market
			if broker is None:
				simulation = simulation or Simulation()
		market.on_state = self._stream_state      # its stream connected / disconnected
		if hasattr(market, "on_features"):
			market.on_features = self._features_changed   # IB's news providers asked again after a reconnect
		self.market = market
		self.environment = alpaca.environment if alpaca is not None else broker.environment if broker is not None else "paper"
		self.simulated = simulation is not None     # orders stay in the gateway (sim.py), the source gives the data only
		self.broker: Broker
		if broker is not None:
			broker.on_order, broker.on_fill, broker.on_state = self._on_order, self._on_fill, self._stream_state
			if hasattr(broker, "on_event"):
				broker.on_event = lambda level, text: self.event(level, text)
			if hasattr(broker, "on_wait"):           # still waiting for the broker (IB Gateway not running): in Status.text
				broker.on_wait = self._broker_waits
			if hasattr(broker, "on_past_fills"):     # the day's fills from before the start (IB, 2026-12-15)
				broker.on_past_fills = self._on_past_fills
			if hasattr(broker, "on_account"):        # the account changed outside the refresh (IB's day P/L came)
				broker.on_account = lambda: self._spawn(self._refresh())
			self.broker = broker
		elif simulation is not None:
			self.broker = SimBroker(self.market, on_order=self._on_order, on_fill=self._on_fill, file=simulation.file,
				cash=simulation.cash, all_hours=simulation.all_hours)
		else:
			self.broker = AlpacaBroker(alpaca, on_order=self._on_order, on_fill=self._on_fill, on_state=self._stream_state)
		self.snapshot: Snapshot | None = None      # for the window; replaced, never changed
		self.loop: asyncio.AbstractEventLoop | None = None
		self._runner: web.AppRunner | None = None
		self._tasks: set[asyncio.Task] = set()
		self._loops: list[asyncio.Task] = []
		self._positions_soon: asyncio.TimerHandle | None = None
		self._stopped = asyncio.Event()
		self._started = asyncio.Event()             # the start is over (ready or failed): what a Welcome says is known
		self._search = AssetSearch()                # SearchSymbols over the source's list of assets
		self._stop_requested = False

	# -- lifecycle ------------------------------------------------------------------

	async def start(self) -> None:
		self.loop = asyncio.get_running_loop()
		app = web.Application()
		app.router.add_get("/", self._handle_ws)
		self._runner = web.AppRunner(app, access_log=None)
		await self._runner.setup()
		await web.TCPSite(self._runner, self.host, self.port).start()
		self.event("info", f"gateway {__version__} listening on ws://{self.host}:{self.port}/ ({'simulated' if self.simulated else self.environment} account, {self.market.provider} data)")
		try:
			if self.simulated:
				await self.market.check()            # the keys: wrong ones fail the start, as with the account
			await self.broker.start()
			await self._refresh()
			self.rest_ok = True
			await self.market.start()
		except Exception as exc:
			self._started.set()
			self._set_status("error", str(exc))
			self.event("error", f"start failed: {exc}")
			raise
		self._started.set()
		self._set_status("ready", "")
		# the clients there already got their Welcome while it waited for the broker (START_WAIT: IB Gateway not
		# running): without the account and the broker's features (IB's news). Sent again, whole (2026-12-22)
		early = list(self.clients)
		for client in early:
			self._welcome(client)
		if early:
			self.event("info", f"{self.broker.name} connected: the Welcome sent again to {len(early)} client(s)")
		self._loops = [self._spawn(self._refresh_loop()), self._spawn(self._poll_loop()), self._spawn(self._snapshot_loop())]

	async def stop(self) -> None:
		self._set_status("stopping")
		for task in self._loops:
			task.cancel()
		for client in list(self.clients):
			await client.ws.close(code=aiohttp.WSCloseCode.GOING_AWAY, message=b"gateway stopping")
		if self._runner is not None:
			await self._runner.cleanup()
		await self.broker.close()
		await self.market.stop()
		if self.alpaca is not None:
			await self.alpaca.close()
		self._stopped.set()

	async def run(self) -> None:
		"""Start and serve until ``request_stop``."""
		try:
			await self.start()
		except BaseException:
			await self.stop()                    # free the port: the window may start another try
			raise
		try:
			await self._stopped.wait()
		finally:
			if self.status.state != "stopping":
				await self.stop()

	def request_stop(self) -> None:
		"""Thread-safe: stop the gateway (the window's Quit). Once only: asked again (the window closing
		after the gateway stopped), the loop may be closed already."""
		if self.loop is None or self._stop_requested or self.loop.is_closed():
			return
		self._stop_requested = True
		try:
			self.loop.call_soon_threadsafe(lambda: self._spawn(self.stop()))
		except RuntimeError:                     # closed between the check and the call
			pass

	def _spawn(self, coro) -> asyncio.Task:
		task = asyncio.get_running_loop().create_task(coro)
		self._tasks.add(task)
		task.add_done_callback(self._task_done)
		return task

	def _task_done(self, task: asyncio.Task) -> None:
		self._tasks.discard(task)
		if not task.cancelled() and task.exception() is not None:
			self.log.error("gateway task failed", exc_info=task.exception())

	# -- state ----------------------------------------------------------------------

	def broadcast(self, msg: Message) -> None:
		data = encode(msg)
		for client in self.clients:
			client.send_raw(data)

	def _set_status(self, state: str | None = None, text: str | None = None) -> None:
		s = self.status
		if state is not None:
			s.state = state
		if text is not None:
			s.text = text
		s.clients = [c.name for c in self.clients]
		s.trading_connected = self.broker.connected
		s.market_data_connected = self.market.connected
		self.broadcast(s)

	def _broker_waits(self, text: str) -> None:
		"""The start still waits for the broker (IB Gateway / TWS not running, its paper notice not accepted): an event
		and the status' text, so that a client says why it has no account yet (2026-12-22: Charts showed green)."""
		self.event("warning", text)
		if self.status.state == "starting":
			self._set_status(text=text)

	def _features_changed(self) -> None:
		"""The data source's features changed (IB Gateway started again with or without news providers): the clients
		get the whole Welcome again, as after the late start (2026-12-23)."""
		if self.status.state != "ready":
			return                                   # (still starting: the Welcome comes with the start)
		for client in list(self.clients):
			self._welcome(client)
		self.event("info", f"{self.broker.name} features now {', '.join(self.features) or 'none'}: the Welcome "
			f"sent again to {len(self.clients)} client(s)")

	def _stream_state(self) -> None:
		trading, market = self.broker.connected, self.market.connected
		if trading != self.status.trading_connected and self.status.state != "stopping":    # not our own stop
			self.event("info" if trading else "warning", f"{self.broker.name} trade updates {'connected' if trading else 'disconnected'}")
		self._set_status()

	def event(self, level: str, text: str, client: str = "") -> None:
		ev = Event(ts=_now(), level=level, text=text, client=client)
		self.events.append(ev)
		self.log.log(logging.getLevelName(level.upper()), "%s%s", f"[{client}] " if client else "", text)
		self.broadcast(ev)

	def _on_order(self, order: Order) -> None:
		self.broadcast(order)

	def _on_fill(self, order: Order, fill) -> None:
		self._keep_fill(fill)
		self.broadcast(fill)
		self.event("info", f"fill {order.id}: {fill.side} {fill.qty:g} {fill.symbol} @ {fill.price:g} ({order.role})")
		self._refresh_positions_soon()

	def _keep_fill(self, fill: Fill) -> bool:
		"""Kept for the clients that connect later (today's only, FILLS_KEPT at most). False: known already."""
		today = _now().date()
		self.fills = [f for f in self.fills if f.ts.date() == today]
		if fill in self.fills or fill.ts.date() != today:
			return False
		self.fills = [*self.fills[-(FILLS_KEPT - 1):], fill]
		return True

	def _on_past_fills(self, fills: list) -> None:
		"""The day's fills from before the start (the broker's): kept and sent, without a line each in the log."""
		for fill in fills:
			if self._keep_fill(fill):
				self.broadcast(fill)

	def _refresh_positions_soon(self) -> None:
		if self._positions_soon is None:
			def run() -> None:
				self._positions_soon = None
				self._spawn(self._refresh_positions())
			self._positions_soon = asyncio.get_running_loop().call_later(0.3, run)

	async def _refresh(self) -> None:
		account = await self.broker.account()
		if self.account is None or msgspec.structs.replace(self.account, ts=None) != account:
			account.ts = _now()
			self.account = account
			self.broadcast(account)
		await self._refresh_positions()

	async def _refresh_positions(self) -> None:
		fresh = await self.broker.positions()
		for symbol in self.positions.keys() - fresh.keys():
			self.broadcast(Position(symbol=symbol, qty=0.0))
		for symbol, p in fresh.items():
			if self.positions.get(symbol) != p:
				self.broadcast(p)
		self.positions = fresh

	async def _refresh_loop(self) -> None:
		failing = False
		while True:
			await asyncio.sleep(self.refresh)
			try:
				await self._refresh()
				failing = False
			except asyncio.CancelledError:
				raise
			except Exception as exc:
				if not failing:
					self.event("warning", f"account / positions refresh failed: {exc}")
				failing = True
			self.rest_ok = not failing

	async def _poll_loop(self) -> None:
		n, failing = 0, False
		every = max(1, round(self.refresh / self.order_poll))
		while True:
			await asyncio.sleep(self.order_poll)
			n += 1
			try:
				await self.broker.poll(fetch_missing=n % every == 0)
				failing = False
			except asyncio.CancelledError:
				raise
			except Exception as exc:
				if not failing:
					self.event("warning", f"orders poll failed: {exc}")
				failing = True

	async def _snapshot_loop(self) -> None:
		while True:
			self.snapshot = Snapshot(self)
			await asyncio.sleep(0.25)

	# -- clients --------------------------------------------------------------------

	async def _handle_ws(self, request: web.Request) -> web.StreamResponse:
		peer = request.remote or "?"
		if not settings_mod.is_allowed(request.remote, self.allowed):
			self.log.warning("connection from %s refused: not this computer and not among the exceptions", peer)
			return web.Response(status=403, text="not allowed: local connections only")
		ws = web.WebSocketResponse(heartbeat=20.0, max_msg_size=1024 * 1024)
		await ws.prepare(request)
		try:
			first = await ws.receive(timeout=HELLO_TIMEOUT)
			hello = decode_client(first.data) if first.type == aiohttp.WSMsgType.BINARY else None
		except Exception:
			hello = None
		problem = None
		if not isinstance(hello, Hello):
			problem = "the first message must be hello"
		elif hello.protocol != PROTOCOL_VERSION:
			problem = f"protocol {hello.protocol} not supported (gateway: {PROTOCOL_VERSION})"
		if problem:
			self.log.warning("connection from %s refused: %s", peer, problem)
			await ws.close(code=aiohttp.WSCloseCode.POLICY_VIOLATION, message=problem.encode())
			return ws
		if not self._started.is_set():
			# A client that is there before the start is over (one that started this gateway) waits for its Welcome:
			# the account and the features (IB: whether it has news) are known only then, and a Welcome is sent once.
			try:
				await asyncio.wait_for(self._started.wait(), START_WAIT)
			except asyncio.TimeoutError:
				pass
		names = {c.name for c in self.clients}
		name, n = hello.client or "client", 2
		while name in names:
			name, n = f"{hello.client or 'client'}-{n}", n + 1
		client = Client(ws, name, peer)
		client.writer = asyncio.get_running_loop().create_task(client.write())
		self._welcome(client)
		self.clients.append(client)
		self.event("info", f"client {name} connected from {peer}")
		self._set_status()
		try:
			async for msg in ws:
				if msg.type != aiohttp.WSMsgType.BINARY:
					continue
				try:
					cmd = decode_client(msg.data)
				except Exception as exc:
					client.send(Event(ts=_now(), level="error", text=f"undecodable message: {exc}"))
					continue
				self._command(client, cmd)
		finally:
			client.writer.cancel()
			self.clients.remove(client)
			self._unsubscribe(client, list(client.quotes | client.bars))
			self.event("info", f"client {name} disconnected")
			self._set_status()
		return ws

	def _welcome(self, client: Client) -> None:
		client.send(Welcome(protocol=PROTOCOL_VERSION, gateway=f"brackfastgw {__version__}", broker=self.broker.name,
			environment=self.broker.environment, account=self.account.account if self.account else "",
			features=self.features))
		client.send(self.status)
		if self.account is not None:
			client.send(self.account)
		for p in self.positions.values():
			client.send(p)
		today = _now().date()
		for o in self.broker.orders.values():
			if o.status not in FINAL or (o.updated_at is not None and o.updated_at.date() == today):
				client.send(o)
		for fill in self.fills:
			if fill.ts.date() == today:
				client.send(fill)

	def _publish_market(self, kind: str, symbol: str, msg: Message) -> None:
		if kind == "quote":
			self.broker.on_quote(msg)                # the simulated account fills its orders from them
		data = None
		for client in self.clients:
			if symbol in (client.quotes if kind == "quote" else client.bars):
				data = data or encode(msg)
				client.send_raw(data)

	def _unsubscribe(self, client: Client, symbols: list[str]) -> None:
		quotes = [s for s in symbols if s in client.quotes]
		bars = [s for s in symbols if s in client.bars]
		client.quotes.difference_update(quotes)
		client.bars.difference_update(bars)
		self.market.remove(quotes, quotes=True, bars=False)
		self.market.remove(bars, quotes=False, bars=True)

	# -- commands ------------------------------------------------------------------

	def _command(self, client: Client, cmd: Any) -> None:
		match cmd:
			case SubmitBracket():
				self._spawn(self.submit_bracket(cmd, client))
			case SubmitOco():
				self._spawn(self.submit_oco(cmd, client))
			case SubmitOrder():
				self._spawn(self.submit_order(cmd, client))
			case ReplaceOrder():
				self._spawn(self.replace(cmd, client))
			case CancelOrder():
				self._spawn(self.cancel(cmd.id, client))
			case CancelAll():
				self._spawn(self.cancel_all(cmd.symbol.upper(), client))
			case ClosePosition():
				self._spawn(self.close_position(cmd.symbol.upper(), client))
			case FlattenAll():
				self._spawn(self.flatten(client))
			case GetBars():
				self._spawn(self._get_bars(cmd, client))
			case GetBarsMany():
				self._spawn(self._get_bars_many(cmd, client))
			case GetAssets():
				self._spawn(self._get_assets(cmd, client))
			case SearchSymbols():
				self._spawn(self._search_symbols(cmd, client))
			case GetSnapshots():
				self._spawn(self._get_snapshots(cmd, client))
			case GetScan():
				self._spawn(self._get_scan(cmd, client))
			case GetNews():
				self._spawn(self._get_news(cmd, client))
			case GetEarnings():
				self._get_earnings(cmd, client)
			case Subscribe():
				symbols = [s.upper() for s in cmd.symbols if SYMBOL_RE.match(s.upper())]
				quotes = [s for s in symbols if cmd.quotes and s not in client.quotes]
				bars = [s for s in symbols if cmd.bars and s not in client.bars]
				client.quotes.update(quotes)
				client.bars.update(bars)
				self.market.add(quotes, quotes=True, bars=False)
				self.market.add(bars, quotes=False, bars=True)
			case Unsubscribe():
				self._unsubscribe(client, [s.upper() for s in cmd.symbols])
			case Hello():
				pass
			case _:
				client.send(Event(ts=_now(), level="error", text=f"unexpected message {type(cmd).__name__}"))

	@staticmethod
	def _name(client: Client | None) -> str:
		return client.name if client is not None else UI_CLIENT

	def _reply(self, client: Client | None, command: str, id: str, problem: str | None, done: str = "") -> None:
		ok = problem is None
		self.event("info" if ok else "warning", f"{command} {id}: {done if ok else problem}".rstrip(": "),
			self._name(client))
		if client is not None:
			client.send(Reply(command=command, id=id, ok=ok, text="" if ok else problem))

	def _check_new(self, id: str, symbol: str, side: str, qty: float) -> str | None:
		if self.status.state != "ready":
			return f"gateway not ready ({self.status.state})"
		if not ID_RE.match(id):
			return "id: 1 to 48 of A-Z a-z 0-9 _ - : ."
		if id in self.broker.orders:
			return "id already used"
		if not SYMBOL_RE.match(symbol):
			return f"invalid symbol {symbol!r}"
		if side not in ("buy", "sell"):
			return f"side must be buy or sell, not {side!r}"
		if not (qty > 0 and float(qty).is_integer()):
			return f"qty must be a whole number of shares > 0, not {qty:g}"
		return None

	async def submit_bracket(self, cmd: SubmitBracket, client: Client | None = None) -> str | None:
		symbol = cmd.symbol.upper()
		limit, stop_entry, tp, sl, sl_limit = (round_price(p) for p in (cmd.limit_price, cmd.stop_price,
			cmd.take_profit, cmd.stop_loss, cmd.stop_loss_limit))
		entry_price = stop_entry if stop_entry is not None else limit      # where the entry triggers / fills
		problem = self._check_new(cmd.id, symbol, cmd.side, cmd.qty)
		if problem is None:
			long = cmd.side == "buy"
			if any(p is not None and not p > 0 for p in (limit, stop_entry, tp, sl, sl_limit)) or tp is None or sl is None:
				problem = "prices must be > 0"
			elif (tp <= sl) if long else (tp >= sl):
				problem = f"take profit must be {'above' if long else 'below'} the stop loss"
			elif entry_price is not None and not ((sl < entry_price < tp) if long else (tp < entry_price < sl)):
				problem = "the entry price must lie between stop loss and take profit"
			elif stop_entry is not None and limit is not None and ((limit < stop_entry) if long else (limit > stop_entry)):
				problem = f"the limit price of a stop limit entry must be {'at or above' if long else 'at or below'} its stop"
			elif cmd.tif not in ("day", "gtc"):
				problem = "tif must be day or gtc"
		if problem is not None:
			self._reply(client, "submit_bracket", cmd.id, problem)
			return problem
		origin, exit_side = self._name(client), "sell" if cmd.side == "buy" else "buy"
		if stop_entry is None:
			kind = "market" if limit is None else "limit"
		else:
			kind = "stop" if limit is None else "stop_limit"
		entry = Order(id=cmd.id, symbol=symbol, side=cmd.side, type=kind, qty=cmd.qty, status="pending", role="entry",
			leg_ids=[f"{cmd.id}.tp", f"{cmd.id}.sl"], limit_price=limit, stop_price=stop_entry, tif=cmd.tif,
			origin=origin, created_at=_now())
		take = Order(id=f"{cmd.id}.tp", symbol=symbol, side=exit_side, type="limit", qty=cmd.qty, status="pending",
			role="take_profit", parent_id=cmd.id, limit_price=tp, tif=cmd.tif, origin=origin, created_at=_now())
		stop = Order(id=f"{cmd.id}.sl", symbol=symbol, side=exit_side, type="stop" if sl_limit is None else "stop_limit",
			qty=cmd.qty, status="pending", role="stop_loss", parent_id=cmd.id, stop_price=sl, limit_price=sl_limit,
			tif=cmd.tif, origin=origin, created_at=_now())
		problem = await self.broker.submit_bracket(entry, take, stop, sl_limit)
		at = {"market": "market", "limit": f"limit {limit}", "stop": f"stop {stop_entry}",
			"stop_limit": f"stop {stop_entry} limit {limit}"}[kind]
		self._reply(client, "submit_bracket", cmd.id, problem, f"{cmd.side} {cmd.qty:g} {symbol} {at}, "
			f"take profit {tp}, stop loss {sl}")
		return problem

	async def submit_oco(self, cmd: SubmitOco, client: Client | None = None) -> str | None:
		"""Exits of an open position: take profit ``id`` and stop loss ``<id>.sl``, one cancels the other."""
		symbol = cmd.symbol.upper()
		tp, sl, sl_limit = (round_price(p) for p in (cmd.take_profit, cmd.stop_loss, cmd.stop_loss_limit))
		problem = self._check_new(cmd.id, symbol, cmd.side, cmd.qty) or self._check_new(f"{cmd.id}.sl", symbol,
			cmd.side, cmd.qty)
		if problem is None:
			sell = cmd.side == "sell"                       # exits of a long position
			if any(p is not None and not p > 0 for p in (tp, sl, sl_limit)) or tp is None or sl is None:
				problem = "prices must be > 0"
			elif (tp <= sl) if sell else (tp >= sl):
				problem = f"take profit must be {'above' if sell else 'below'} the stop loss"
			elif sl_limit is not None and ((sl_limit > sl) if sell else (sl_limit < sl)):
				problem = f"the stop loss's limit must be {'at or below' if sell else 'at or above'} its stop"
			elif cmd.tif not in ("day", "gtc"):
				problem = "tif must be day or gtc"
		if problem is not None:
			self._reply(client, "submit_oco", cmd.id, problem)
			return problem
		origin = self._name(client)
		take = Order(id=cmd.id, symbol=symbol, side=cmd.side, type="limit", qty=cmd.qty, status="pending",
			role="take_profit", leg_ids=[f"{cmd.id}.sl"], limit_price=tp, tif=cmd.tif, origin=origin, created_at=_now())
		stop = Order(id=f"{cmd.id}.sl", symbol=symbol, side=cmd.side, type="stop" if sl_limit is None else "stop_limit",
			qty=cmd.qty, status="pending", role="stop_loss", parent_id=cmd.id, stop_price=sl, limit_price=sl_limit,
			tif=cmd.tif, origin=origin, created_at=_now())
		problem = await self.broker.submit_oco(take, stop, sl_limit)
		self._reply(client, "submit_oco", cmd.id, problem, f"{cmd.side} {cmd.qty:g} {symbol}: take profit {tp}, "
			f"stop loss {sl}")
		return problem

	async def submit_order(self, cmd: SubmitOrder, client: Client | None = None) -> str | None:
		symbol = cmd.symbol.upper()
		limit, stop = round_price(cmd.limit_price), round_price(cmd.stop_price)
		problem = self._check_new(cmd.id, symbol, cmd.side, cmd.qty)
		if problem is None:
			if cmd.type not in ("market", "limit", "stop", "stop_limit"):
				problem = f"unknown type {cmd.type!r}"
			elif (limit is None) == (cmd.type in ("limit", "stop_limit")):
				problem = f"a {cmd.type} order {'needs' if limit is None else 'has no'} limit price"
			elif (stop is None) == (cmd.type in ("stop", "stop_limit")):
				problem = f"a {cmd.type} order {'needs' if stop is None else 'has no'} stop price"
			elif any(p is not None and not p > 0 for p in (limit, stop)):
				problem = "prices must be > 0"
			elif cmd.tif not in ("day", "gtc", "ioc", "fok", "opg", "cls"):
				problem = f"unknown tif {cmd.tif!r}"
			elif cmd.extended_hours:
				problem = extended_hours_problem(self.broker.name, cmd.type, cmd.tif) or None
		if problem is not None:
			self._reply(client, "submit_order", cmd.id, problem)
			return problem
		order = Order(id=cmd.id, symbol=symbol, side=cmd.side, type=cmd.type, qty=cmd.qty, status="pending",
			limit_price=limit, stop_price=stop, tif=cmd.tif, origin=self._name(client), created_at=_now(),
			extended_hours=cmd.extended_hours)
		problem = await self.broker.submit_order(order, cmd.extended_hours)
		self._reply(client, "submit_order", cmd.id, problem, f"{cmd.side} {cmd.qty:g} {symbol} {cmd.type}")
		return problem

	async def replace(self, cmd: ReplaceOrder, client: Client | None = None) -> str | None:
		o = self.broker.orders.get(cmd.id)
		limit, stop = round_price(cmd.limit_price), round_price(cmd.stop_price)
		problem = None
		if o is None:
			problem = "unknown order"
		elif o.status in FINAL:
			problem = f"already {o.status}"
		elif o.type == "market":
			problem = "a market order has no price"
		elif limit is not None and o.type not in ("limit", "stop_limit"):
			problem = f"a {o.type} order has no limit price"
		elif stop is not None and o.type not in ("stop", "stop_limit"):
			problem = f"a {o.type} order has no stop price"
		elif any(p is not None and not p > 0 for p in (limit, stop, cmd.qty)):
			problem = "prices and qty must be > 0"
		elif limit is None and stop is None and cmd.qty is None:
			problem = "nothing to change"
		if problem is None:
			problem = await self.broker.replace(o, qty=cmd.qty, limit_price=limit, stop_price=stop)
		what = ", ".join(f"{n} {v:g}" for n, v in (("limit", limit), ("stop", stop), ("qty", cmd.qty)) if v is not None)
		self._reply(client, "replace_order", cmd.id, problem, what)
		return problem

	async def cancel(self, id: str, client: Client | None = None) -> str | None:
		o = self.broker.orders.get(id)
		parent = self.broker.orders.get(o.parent_id) if o is not None and o.parent_id else None
		if parent is not None and parent.role == "take_profit" and parent.status not in FINAL:
			o = parent                   # an OCO's stop loss: Alpaca cancels both with the take profit (its order)
		problem = "unknown order" if o is None else await self.broker.cancel(o)
		self._reply(client, "cancel_order", id, problem, "cancel sent")
		return problem

	def _cancelable(self, symbol: str) -> list[Order]:
		"""Working orders of a symbol ("" all), without the legs of a working entry (they go with it)."""
		working = self.broker.working(symbol or None)
		ids = {o.id for o in working}
		return [o for o in working if not (o.parent_id and o.parent_id in ids)]

	async def cancel_all(self, symbol: str, client: Client | None = None) -> None:
		orders = self._cancelable(symbol)
		problems = [p for p in await asyncio.gather(*(self.broker.cancel(o) for o in orders)) if p]
		self._reply(client, "cancel_all", symbol or "*", "; ".join(problems) or None, f"{len(orders)} order(s)")

	async def close_position(self, symbol: str, client: Client | None = None) -> None:
		orders = self._cancelable(symbol)
		for o in orders:
			await self.broker.cancel(o)
		if orders and not await self.broker.wait_canceled(orders):
			self.event("warning", f"close {symbol}: cancels still pending, closing anyway", self._name(client))
		if symbol not in self.positions:
			await self._refresh_positions()
		if symbol not in self.positions:
			self._reply(client, "close_position", symbol, None, f"{len(orders)} order(s) canceled, no position")
			return
		try:
			order = await self.broker.close_position(symbol, self._name(client))
		except Exception as exc:
			self._reply(client, "close_position", symbol, str(exc))
			return
		self._reply(client, "close_position", symbol, None, f"close order {order.id}")

	async def flatten(self, client: Client | None = None) -> None:
		try:
			closing = await self.broker.flatten()
		except Exception as exc:
			self._reply(client, "flatten_all", "*", str(exc))
			return
		self._reply(client, "flatten_all", "*", None, f"orders canceled, {closing} position(s) closing")

	async def _get_bars(self, cmd: GetBars, client: Client) -> None:
		client.send(await self.market.get_bars(GetBars(request_id=cmd.request_id, symbol=cmd.symbol.upper(),
			timeframe=cmd.timeframe, start=cmd.start, end=cmd.end, limit=cmd.limit)))

	async def _get_bars_many(self, cmd: GetBarsMany, client: Client) -> None:
		"""Many symbols' bars at once, where the data source has it ("bars_many")."""
		from .market import TIMEFRAMES
		fetch = getattr(self.market, "get_bars_many", None)
		symbols = [s.upper() for s in cmd.symbols if SYMBOL_RE.match(s.upper())]
		answer = lambda text, bars={}: BarsMany(request_id=cmd.request_id, timeframe=cmd.timeframe, bars=bars, text=text)
		if fetch is None or "bars_many" not in getattr(self.market, "features", ()):
			client.send(answer(f"{self.market.provider}: no bars of many symbols at once"))
			return
		if cmd.timeframe not in TIMEFRAMES:
			client.send(answer(f"unknown timeframe {cmd.timeframe!r}; one of {', '.join(TIMEFRAMES)}"))
			return
		if not symbols or len(symbols) > BARS_MANY:
			client.send(answer(f"{len(symbols)} symbols: 1 to {BARS_MANY} at once"))
			return
		try:
			bars = await fetch(symbols, cmd.timeframe, cmd.start, cmd.end)
		except Exception as exc:
			self.log.warning("bars of %d symbols %s failed: %s", len(symbols), cmd.timeframe, exc)
			client.send(answer(str(exc)))
			return
		client.send(answer("", bars))

	async def _get_assets(self, cmd: GetAssets, client: Client) -> None:
		"""The data source's list of assets (a screener's universe); a source without one says so."""
		fetch = getattr(self.market, "get_assets", None)
		if fetch is None or "assets" not in getattr(self.market, "features", ()):
			client.send(Assets(request_id=cmd.request_id, assets=[], text=f"{self.market.provider}: no list of assets"))
			return
		try:
			assets = await fetch()
		except Exception as exc:
			self.log.warning("assets failed: %s", exc)
			client.send(Assets(request_id=cmd.request_id, assets=[], text=str(exc)))
			return
		client.send(Assets(request_id=cmd.request_id, assets=assets))

	@property
	def features(self) -> list[str]:
		"""Welcome.features: the data source's, and the symbol search where it has a list of assets (a source with a
		search of its own, IB, names it itself)."""
		features = list(getattr(self.market, "features", ()))
		return features + ["symbol_search"] if "assets" in features and "symbol_search" not in features else features

	async def _search_symbols(self, cmd: SearchSymbols, client: Client) -> None:
		"""The symbols matching a symbol box's text: the data source's own search (IB: the newest query wins, an older
		one waiting gets no answer), else from its list of assets (kept by the source)."""
		if "symbol_search" not in self.features:
			client.send(Symbols(request_id=cmd.request_id, query=cmd.query, assets=[],
				text=f"{self.market.provider}: no symbol search"))
			return
		search = getattr(self.market, "search_symbols", None)
		if search is not None:
			try:
				found = await search(cmd.query, max(1, min(cmd.limit, 50)))
			except Exception as exc:
				self.log.info("symbol search %r: %s", cmd.query, exc)
				client.send(Symbols(request_id=cmd.request_id, query=cmd.query, assets=[], text=str(exc)))
				return
			if found is not None:                    # None: a newer query is answered instead
				client.send(Symbols(request_id=cmd.request_id, query=cmd.query, assets=found))
			return
		try:
			assets = await self.market.get_assets()
		except Exception as exc:
			self.log.warning("symbol search failed: %s", exc)
			client.send(Symbols(request_id=cmd.request_id, query=cmd.query, assets=[], text=str(exc)))
			return
		found = self._search(assets, cmd.query, max(1, min(cmd.limit, 50)))
		client.send(Symbols(request_id=cmd.request_id, query=cmd.query, assets=found))

	async def _get_snapshots(self, cmd: GetSnapshots, client: Client) -> None:
		"""Many symbols' numbers of the day (none: the whole market, where the source has it)."""
		features = getattr(self.market, "features", ())
		symbols = [s.upper() for s in cmd.symbols if SYMBOL_RE.match(s.upper())]
		fetch = getattr(self.market, "get_snapshots", None)
		if fetch is None or ("market_snapshot" if not symbols else "snapshots") not in features:
			what = "the whole market" if not symbols else "snapshots"
			client.send(Snapshots(request_id=cmd.request_id, snapshots=[], text=f"{self.market.provider}: no {what}"))
			return
		try:
			snapshots, delay = await fetch(symbols)
		except Exception as exc:
			self.log.warning("snapshots failed: %s", exc)
			client.send(Snapshots(request_id=cmd.request_id, snapshots=[], text=str(exc)))
			return
		client.send(Snapshots(request_id=cmd.request_id, snapshots=snapshots, delay=delay))

	async def _get_scan(self, cmd: GetScan, client: Client) -> None:
		"""A scan of the broker's own market scanner (IB), where the data source has one."""
		scan = getattr(self.market, "scan", None)
		if scan is None or "scanner" not in getattr(self.market, "features", ()):
			client.send(Scan(request_id=cmd.request_id, code=cmd.code, symbols=[],
				text=f"{self.market.provider}: no market scanner"))
			return
		try:
			symbols = await scan(cmd.code, dict(cmd.filters), cmd.rows)
		except Exception as exc:
			self.log.warning("scan %s failed: %s", cmd.code, exc)
			client.send(Scan(request_id=cmd.request_id, code=cmd.code, symbols=[], text=str(exc)))
			return
		client.send(Scan(request_id=cmd.request_id, code=cmd.code, symbols=symbols))

	async def _get_news(self, cmd: GetNews, client: Client) -> None:
		"""The newest stories about the symbols, where the data source has news (Alpaca, IB's providers)."""
		symbols = [s.upper() for s in cmd.symbols if SYMBOL_RE.match(s.upper())]
		fetch = getattr(self.market, "get_news", None)
		if fetch is None or "news" not in getattr(self.market, "features", ()):
			client.send(News(request_id=cmd.request_id, text=f"{self.market.provider}: no news"))
			return
		if cmd.symbols and not symbols:              # (none at all: the whole market's news)
			client.send(News(request_id=cmd.request_id, text="no symbols"))
			return
		try:
			if cmd.end is not None:
				if "news_range" not in getattr(self.market, "features", ()):
					client.send(News(request_id=cmd.request_id, text=f"{self.market.provider}: no news of a past time span"))
					return
				items = await fetch(symbols, max(1, min(cmd.limit, NEWS_MAX)), cmd.start, cmd.end)
			else:
				items = await fetch(symbols, max(1, min(cmd.limit, NEWS_MAX)), cmd.start)
		except Exception as exc:
			self.log.warning("news failed: %s", exc)
			client.send(News(request_id=cmd.request_id, text=str(exc)))
			return
		client.send(News(request_id=cmd.request_id, items=items))

	def _get_earnings(self, cmd: GetEarnings, client: Client) -> None:
		"""The companies' earnings reports as far as read from SEC EDGAR (sectors.py)."""
		sectors = getattr(self.market, "sectors", None)
		if sectors is None or "earnings" not in getattr(self.market, "features", ()):
			client.send(Earnings(request_id=cmd.request_id, text=f"{self.market.provider}: no earnings reports"))
			return
		symbols = [s.upper() for s in cmd.symbols if SYMBOL_RE.match(s.upper())]
		client.send(Earnings(request_id=cmd.request_id, earnings=sectors.earnings(symbols)))

	async def clear_sec(self) -> None:
		"""What was read from SEC EDGAR (sectors, earnings reports) forgotten, the file removed: read anew."""
		sectors = getattr(self.market, "sectors", None)
		if sectors is not None:
			sectors.clear()
			self.event("info", "SEC EDGAR data cleared: read again in the background")

	async def clear_bar_cache(self, source: str = "") -> None:
		"""The bars kept on disk for a data source removed ("": every source). This gateway's own source keeps its
		(empty) file, another source's file goes too."""
		cache = self.market.cache
		if cache is None:
			return
		for name in [source] if source else cache.sources():
			try:
				await asyncio.to_thread(lambda: cache.clear(name, remove=name != self.market.source))
			except Exception as exc:
				self.event("warning", f"bar cache {name} not cleared: {exc}")
			else:
				self.event("info", f"bar cache {name} cleared")

	async def reset_simulation(self) -> None:
		"""The simulated account as new: no orders, no positions, the starting cash."""
		if isinstance(self.broker, SimBroker):
			await self.broker.reset()
			await self._refresh()
			self.event("info", "simulated account reset")

	# -- from the window (other thread) ------------------------------------------------

	def call(self, coro_fn, *args) -> None:
		"""Run ``coro_fn(*args)`` on the gateway's loop; thread-safe."""
		if self.loop is not None:
			self.loop.call_soon_threadsafe(lambda: self._spawn(coro_fn(*args)))
