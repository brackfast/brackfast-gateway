"""Massive (formerly Polygon.io) as the gateway's market data: history, the instrument's name, live bars and prices.

It stands where ``market.MarketRelay`` stands for Alpaca (the same methods), with the simulated account as the
broker (``sim.py``): Massive has market data, no orders. It needs a Massive API key (``config.cfg``, section
``[massive]``, ``api_key``; or the environment variable ``MASSIVE_API_KEY``).

- History: ``/v2/aggs/ticker/{symbol}/range/{multiplier}/{timespan}/{from}/{to}`` (custom bars), split adjusted,
  newest first, ``next_url`` followed until there are enough. Extended hours are included. Its ``limit`` counts
  the minute (or day) bars it is built from, not the bars sent: always the most (50,000). Daily and monthly bars
  are at New York midnight already; weekly bars at Sunday's: put at Monday's, as Alpaca's.
- Live (websocket, ``wss://delayed.massive.com/stocks`` or ``wss://socket.massive.com/stocks``, the plan decides):
  the second bars (``A``) are folded into the forming 1m bar, the minute bars (``AM``) sent as the complete bars;
  a minute that ends without its ``AM`` is completed from the second bars a few seconds later. Quotes: with the
  real-time feed Massive's quotes (``Q``, bid and ask), with the delayed one (which has no quotes) each second bar's
  close as bid and ask.
- What a plan includes: every plan has the history (Basic: end of day, 2 years); the websocket needs Starter or more
  (15 minutes delayed), real-time and quotes Advanced. A stream the plan does not include is refused at login:
  logged, tried again every few minutes.
- A screener's data (GetAssets, GetSnapshots), on every plan: the assets from ``/v3/reference/tickers`` (1000 a
  page, ``next_url``; about 12 pages; kept ASSETS_KEEP). Snapshots from ``/v2/snapshot/.../tickers`` where the plan
  has them (Starter: 15 minutes delayed, Advanced: real-time); the free plan (Basic: no snapshots, 5 requests a
  minute, end of day) from the grouped daily bars ``/v2/aggs/grouped/locale/us/market/stocks/{date}``: every
  ticker's day bar in one request, the last two trading days give last and previous close (``delay`` "end_of_day";
  past days kept for the gateway's run). Requests the plan's limit refuses (429) are waited for, PATIENT times.
  The regular session's close for the extended hours' change (``SnapshotData.close``), a watchlist's symbols on a
  plan with snapshots: ``/v3/snapshot`` (250 a request), its ``session.close`` after the session, its
  ``session.previous_close`` before it; not during 9:30 - 16:00 New York, not on the free plan (end of day only).
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import Any, Callable
from urllib.parse import quote as urlquote
from zoneinfo import ZoneInfo

import aiohttp
import msgspec

from ..protocol import AssetData, Bar, BarData, Bars, GetBars, Quote, SnapshotData
from .barcache import BarCache

NEW_YORK = ZoneInfo("America/New_York")
REST_URL = "https://api.massive.com"
STREAMS = {"delayed": "wss://delayed.massive.com/stocks", "realtime": "wss://socket.massive.com/stocks"}
FEEDS = tuple(STREAMS)
MAX_BARS = 50_000
MAX_PAGES = 25                                   # next_url pages a history request follows at most
MINUTE = timedelta(minutes=1)
DAY = timedelta(days=1)
COMPLETE_DELAY = 5.0                             # s after a minute's last second bar without its AM: completed here
STALE = 70.0                                     # s without a second bar: the forming minute is over
RETRIES = 3                                      # HTTP 429 (too many requests): tries in all
PATIENT = 12                                     # tries for a screener's requests (the free plan: 5 a minute)
ASSETS_KEEP = timedelta(hours=12)                # the list of assets is asked again after this
ASSET_PAGES = 40                                 # reference pages at most (1000 each)
SKIP_TYPES = frozenset({"WARRANT", "RIGHT", "UNIT", "BASKET", "LT"})    # not in a screener's universe

# timeframe -> (multiplier, Massive's timespan, a bar's length)
TIMEFRAMES: dict[str, tuple[int, str, timedelta]] = {
	"1m": (1, "minute", MINUTE),
	"2m": (2, "minute", 2 * MINUTE),
	"5m": (5, "minute", 5 * MINUTE),
	"15m": (15, "minute", 15 * MINUTE),
	"30m": (30, "minute", 30 * MINUTE),
	"1h": (1, "hour", timedelta(hours=1)),
	"1D": (1, "day", DAY),
	"1W": (1, "week", timedelta(weeks=1)),
	"1M": (1, "month", timedelta(days=31)),
}


class MassiveError(Exception):
	pass


def lookback(timeframe: str, limit: int) -> timedelta:
	"""How far back ``limit`` bars reach at most (as market.lookback)."""
	step = TIMEFRAMES[timeframe][2]
	if step < DAY:
		return max(step * limit * 3, timedelta(days=5))
	return step * limit * 1.6 + timedelta(days=7)


def _ms(ts: datetime) -> int:
	return int(ts.timestamp() * 1000)


def _at(ms: float) -> datetime:
	return datetime.fromtimestamp(ms / 1000, timezone.utc)


def bucket(ts: datetime, timeframe: str) -> datetime:
	"""The start of the protocol's bar ``ts`` belongs to: multiples of the bar's length (UTC) below a day, New York
	midnight of the day, of the week's Monday (Massive: Sunday), of the month's first day."""
	step = TIMEFRAMES[timeframe][2]
	if step < DAY:
		seconds = int(step.total_seconds())
		return datetime.fromtimestamp(int(ts.timestamp()) // seconds * seconds, timezone.utc)
	day: date = ts.astimezone(NEW_YORK).date()
	if timeframe == "1W":
		day += timedelta(days=1) if day.weekday() == 6 else -timedelta(days=day.weekday())
	elif timeframe == "1M":
		day = day.replace(day=1)
	return datetime.combine(day, dtime(0), NEW_YORK).astimezone(timezone.utc)


def bars_of(results: list[dict], timeframe: str) -> list[BarData]:
	"""Custom bars' ``results`` (either order) as the protocol's bars, oldest first. A row sent twice (pages
	overlapping) counts once; rows of one protocol bar are one bar (the first open, the highest high, the lowest
	low, the last close, the volumes added)."""
	rows: dict[int, tuple[float, float, float, float, float]] = {}
	for row in results or []:
		try:
			rows[int(row["t"])] = (float(row["o"]), float(row["h"]), float(row["l"]), float(row["c"]),
				float(row.get("v") or 0))
		except (KeyError, TypeError, ValueError):
			continue
	out: dict[datetime, BarData] = {}
	for t in sorted(rows):
		o, h, l, c, v = rows[t]
		start = bucket(_at(t), timeframe)
		bar = out.get(start)
		if bar is None:
			out[start] = BarData(start, o, h, l, c, v)
		else:
			bar.high, bar.low, bar.close, bar.volume = max(bar.high, h), min(bar.low, l), c, bar.volume + v
	return list(out.values())


class _Forming:
	"""The minute being built from second bars."""
	__slots__ = ("ts", "open", "high", "low", "close", "volume", "dirty", "touched")

	def __init__(self, ts: datetime, o: float, h: float, l: float, c: float, v: float, now: float) -> None:
		self.ts = ts
		self.open, self.high, self.low, self.close, self.volume = o, h, l, c, v
		self.dirty = True
		self.touched = now

	def add(self, h: float, l: float, c: float, v: float, now: float) -> None:
		self.high, self.low, self.close = max(self.high, h), min(self.low, l), c
		self.volume += v
		self.dirty = True
		self.touched = now

	def bar(self, symbol: str, complete: bool = False) -> Bar:
		return Bar(symbol=symbol, ts=self.ts, open=self.open, high=self.high, low=self.low, close=self.close,
			volume=self.volume, complete=complete)


class MassiveRelay:
	provider = "Massive"
	source = "massive"                           # the bar cache's file

	def __init__(self, api_key: str, *, feed: str = "delayed", publish: Callable[[str, str, Any], None] = lambda *a: None,
			on_state: Callable[[], None] = lambda: None, cache: BarCache | None = None, bar_interval: float = 0.25,
			quote_interval: float = 0.1, complete_delay: float = COMPLETE_DELAY, rest_url: str = REST_URL,
			stream_url: str | None = None, log: logging.Logger | None = None,
			clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
		self.api_key = (api_key or "").strip()
		self.feed = feed if feed in STREAMS else "delayed"
		self.publish = publish                    # (kind "bar" / "quote", symbol, message); the gateway sets both
		self.on_state = on_state                  # the stream connected / disconnected
		self.cache = cache
		self.bar_interval = bar_interval
		self.quote_interval = quote_interval
		self.complete_delay = complete_delay
		self.rest_url = rest_url.rstrip("/")
		self.stream_url = stream_url or STREAMS[self.feed]
		self.log = log or logging.getLogger("brackfast_gateway.massive")
		self.clock = clock
		self.connected = False
		self._session: aiohttp.ClientSession | None = None
		self._requests = asyncio.Semaphore(2)     # REST requests at a time
		self._names: dict[str, str] = {}
		self._quote_refs: dict[str, int] = {}
		self._bar_refs: dict[str, int] = {}
		self._forming: dict[str, _Forming] = {}
		self._completed: dict[str, datetime] = {} # the newest minute whose AM was sent, per symbol
		self._quotes: dict[str, Quote] = {}       # newest quote not sent yet
		self._last: dict[str, Quote] = {}         # the stream's newest price per subscribed symbol (latest_quote)
		self._subscribed: set[str] = set()        # channels (AM.AAPL, ...) the stream has been asked for
		self._authenticated = False
		self._ws: aiohttp.ClientWebSocketResponse | None = None
		self._stream: asyncio.Task | None = None
		self._flusher: asyncio.Task | None = None
		self._tasks: set[asyncio.Task] = set()
		self._stopping = False
		self._assets: tuple[datetime, list[AssetData]] | None = None    # GetAssets: (when asked, the list)
		self._grouped: dict[date, list[dict]] = {}   # past trading days' grouped day bars (the free plan's snapshot)
		self.has_snapshots: bool | None = None    # the plan's snapshots: None not asked yet, False refused (free)

	@property
	def symbols(self) -> int:
		return len(self._quote_refs.keys() | self._bar_refs.keys())

	async def start(self) -> None:
		self._flusher = asyncio.get_running_loop().create_task(self._flush_loop())

	async def stop(self) -> None:
		self._stopping = True
		for task in (self._flusher, self._stream, *self._tasks):
			if task is not None:
				task.cancel()
		if self._ws is not None:
			await self._ws.close()
		if self._session is not None:
			await self._session.close()
		if self.cache is not None:
			self.cache.close()

	async def check(self) -> None:
		"""The key: none, or one Massive refuses, fails the start."""
		if not self.api_key:
			raise MassiveError("no Massive API key: put api_key under [massive] in config.cfg, or set MASSIVE_API_KEY")
		await self._get("/v1/marketstatus/now")

	def _http(self) -> aiohttp.ClientSession:
		if self._session is None:
			self._session = aiohttp.ClientSession(headers={"Authorization": f"Bearer {self.api_key}"},
				timeout=aiohttp.ClientTimeout(total=30))
		return self._session

	# -- REST ---------------------------------------------------------------------------

	async def _get(self, path_or_url: str, params: dict[str, str] | None = None, retries: int = RETRIES) -> dict:
		"""A REST answer as JSON; HTTP 429 waited for and tried again (``retries`` tries in all), other errors as
		MassiveError."""
		url = path_or_url if path_or_url.startswith("http") else self.rest_url + path_or_url
		for attempt in range(1, retries + 1):
			async with self._requests:
				async with self._http().get(url, params=params) as response:
					body = await response.read()
					status = response.status
					retry_after = response.headers.get("Retry-After", "")
			if status == 429 and attempt < retries:
				wait = float(retry_after) if retry_after.replace(".", "", 1).isdigit() else 12.0
				self.log.info("Massive: too many requests, again in %.0f s", wait)
				await asyncio.sleep(min(wait, 60.0))
				continue
			try:
				data = msgspec.json.decode(body)
			except msgspec.DecodeError:
				data = None
			if status >= 400 or not isinstance(data, dict) or data.get("status") in ("ERROR", "NOT_AUTHORIZED"):
				message = (data.get("message") or data.get("error")) if isinstance(data, dict) else None
				if status == 429:
					message = message or "too many requests (the plan's limit per minute)"
				raise MassiveError(f"Massive: {message}" if message else f"Massive answered HTTP {status}")
			return data
		raise MassiveError("Massive: too many requests")     # not reached

	# -- a screener's data --------------------------------------------------------

	features = ("assets", "snapshots", "market_snapshot")    # Welcome.features: on every plan (see the module)

	async def get_assets(self) -> list[AssetData]:
		"""The active US stocks and ETFs (not warrants, rights, units), by symbol; kept ASSETS_KEEP."""
		now = self.clock()
		if self._assets is not None and now - self._assets[0] < ASSETS_KEEP:
			return self._assets[1]
		url: str | None = "/v3/reference/tickers"
		params: dict[str, str] | None = {"market": "stocks", "active": "true", "limit": "1000"}
		rows: list[dict] = []
		for _page in range(ASSET_PAGES):
			if not url:
				break
			data = await self._get(url, params, retries=PATIENT)
			rows.extend(data.get("results") or [])
			url, params = data.get("next_url"), None
		assets = sorted({r["ticker"]: AssetData(symbol=r["ticker"], name=r.get("name") or "",
			exchange=r.get("primary_exchange") or "") for r in rows
			if r.get("ticker") and r.get("type") not in SKIP_TYPES}.values(), key=lambda a: a.symbol)
		for a in assets:
			self._names.setdefault(a.symbol, a.name)
		self._assets = (now, assets)
		return assets

	async def get_snapshots(self, symbols: list[str]) -> tuple[list[SnapshotData], str]:
		"""The symbols' numbers of the day (none: the whole market) and how old they are: the plan's snapshots
		(Starter and more), else (the free plan) the last two trading days' grouped day bars, end of day."""
		if self.has_snapshots is not False:
			params = {"tickers": ",".join(symbols)} if symbols else None
			try:
				data = await self._get("/v2/snapshot/locale/us/markets/stocks/tickers", params)
			except MassiveError as exc:
				if "too many" in str(exc).lower():
					raise
				self.has_snapshots = False           # the free plan: not asked again during this run
				self.log.info("Massive: no snapshots on this plan (%s): the grouped day bars, end of day", exc)
			else:
				self.has_snapshots = True
				out = [d for d in (massive_snapshot(t) for t in data.get("tickers") or []) if d is not None]
				if symbols:                          # a watchlist: the regular close for the extended hours' change
					try:
						closes = await self._session_closes([d.symbol for d in out])
					except MassiveError as exc:
						self.log.info("Massive: no session closes (%s)", exc)
						closes = {}
					for d in out:
						d.close = closes.get(d.symbol, 0.0)
				return sorted(out, key=lambda d: d.symbol), ("realtime" if self.feed == "realtime" else "delayed")
		days = await self._last_days(2)
		if not days:
			raise MassiveError("Massive: no trading day's bars in the last days")
		latest = days[0][1]
		previous = {r.get("T"): (float(r.get("c") or 0), float(r.get("v") or 0)) for r in days[1][1]} if len(days) > 1 else {}
		wanted = set(symbols)
		out = [SnapshotData(symbol=r["T"], ts=_at(r.get("t") or 0), last=float(r.get("c") or 0),
			prev_close=previous.get(r["T"], (0.0, 0.0))[0], open=float(r.get("o") or 0), high=float(r.get("h") or 0),
			low=float(r.get("l") or 0), volume=float(r.get("v") or 0), prev_volume=previous.get(r["T"], (0.0, 0.0))[1])
			for r in latest if r.get("T") and (not wanted or r["T"] in wanted) and r.get("c")]
		return sorted(out, key=lambda d: d.symbol), "end_of_day"

	async def _session_closes(self, symbols: list[str]) -> dict[str, float]:
		"""Outside the regular session (9:30 - 16:00 New York): each symbol's last regular close from the unified
		snapshot (after the session: its ``close``, before it: its ``previous_close``); {} during the session."""
		now = self.clock().astimezone(NEW_YORK)
		regular = now.weekday() < 5 and dtime(9, 30) <= now.time() < dtime(16)
		if regular or not symbols:
			return {}
		before = now.weekday() < 5 and now.time() < dtime(9, 30)
		out: dict[str, float] = {}
		for k in range(0, len(symbols), 250):
			part = symbols[k:k + 250]
			data = await self._get("/v3/snapshot", {"ticker.any_of": ",".join(part), "limit": "250"})
			for r in data.get("results") or []:
				session = r.get("session") or {}
				close = float(session.get("previous_close" if before else "close") or 0)
				if r.get("ticker") and close > 0:
					out[r["ticker"]] = close
		return out

	async def _last_days(self, n: int) -> list[tuple[date, list[dict]]]:
		"""The newest ``n`` trading days' grouped day bars, newest first (weekends not asked, holidays found empty;
		at most ten days back)."""
		today = self.clock().astimezone(NEW_YORK).date()
		found: list[tuple[date, list[dict]]] = []
		for back in range(11):
			day = today - timedelta(days=back)
			if day.weekday() >= 5:
				continue
			rows = await self._grouped_day(day, today)
			if rows:
				found.append((day, rows))
				if len(found) == n:
					break
		return found

	async def _grouped_day(self, day: date, today: date) -> list[dict]:
		"""Every ticker's day bar of one day (``/v2/aggs/grouped``); a past day's kept, today's asked each time (the
		free plan has it only after the close: refused or empty before)."""
		if day in self._grouped:
			return self._grouped[day]
		try:
			data = await self._get(f"/v2/aggs/grouped/locale/us/market/stocks/{day.isoformat()}", {"adjusted": "true"},
				retries=PATIENT)
		except MassiveError as exc:
			if day < today or "too many" in str(exc).lower():
				raise
			return []                                # today's not there yet
		rows = data.get("results") or []
		if day < today:
			self._grouped[day] = rows
		return rows

	async def _fetch(self, symbol: str, timeframe: str, start: datetime, end: datetime, limit: int) -> list[BarData]:
		"""The newest ``limit`` bars with start <= ts <= end, newest first."""
		multiplier, timespan, step = TIMEFRAMES[timeframe]
		hi = min(end, self.clock())
		if hi < start:
			return []
		# a week's bar is at Sunday: asked from the day before ``start``
		lo = start - DAY if timeframe == "1W" else start
		url = (f"/v2/aggs/ticker/{urlquote(symbol, safe='.')}/range/{multiplier}/{timespan}/{_ms(lo)}/{_ms(hi)}")
		params: dict[str, str] | None = {"adjusted": "true", "sort": "desc", "limit": str(MAX_BARS)}
		rows: list[dict] = []
		for _page in range(MAX_PAGES):
			data = await self._get(url, params)
			rows += data.get("results") or []
			url, params = data.get("next_url") or "", None
			if not url or len({bucket(_at(r["t"]), timeframe) for r in rows if "t" in r}) >= limit:
				break
		bars = [b for b in reversed(bars_of(rows, timeframe)) if start <= b.ts <= end]
		return bars[:limit]

	async def get_bars(self, req: GetBars) -> Bars:
		if req.timeframe not in TIMEFRAMES:
			return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=[],
				text=f"unknown timeframe {req.timeframe!r}; one of {', '.join(TIMEFRAMES)}")
		limit = max(1, min(req.limit, MAX_BARS))
		end = req.end or self.clock()
		start = req.start or end - lookback(req.timeframe, limit)
		step = TIMEFRAMES[req.timeframe][2]
		fetch = lambda lo, hi, n: self._fetch(req.symbol, req.timeframe, lo, hi, n)
		try:
			if self.cache is None or not self.cache.enabled:
				rows = await fetch(start, end, limit)
			else:
				rows = await self.cache.get(self.source, req.symbol, req.timeframe, step, start, end, limit, fetch,
					aligned=step < DAY)
		except Exception as exc:
			self.log.warning("bars %s %s failed: %s", req.symbol, req.timeframe, exc)
			return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=[], text=str(exc))
		rows.reverse()
		return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=rows,
			name=await self.name(req.symbol))

	async def name(self, symbol: str) -> str:
		"""The instrument's name (ticker overview); "" when Massive does not know it or is not reached."""
		if symbol not in self._names:
			try:
				data = await self._get(f"/v3/reference/tickers/{urlquote(symbol, safe='.')}")
				self._names[symbol] = str((data.get("results") or {}).get("name") or "")
			except Exception as exc:
				self.log.info("name %s: %s", symbol, exc)
				return ""
		return self._names[symbol]

	async def latest_quote(self, symbol: str) -> Quote | None:
		"""The stream's newest price when it has sent one for the symbol; else the snapshot's quote (bid and ask),
		last trade or minute (plans with snapshots); else the newest 1m bar's close of the last days."""
		if symbol in self._last:
			return self._last[symbol]
		try:
			data = await self._get(f"/v2/snapshot/locale/us/markets/stocks/tickers/{urlquote(symbol, safe='.')}")
			quote = snapshot_quote(symbol, data.get("ticker") or {})
			if quote is not None:
				return quote
		except MassiveError as exc:
			self.log.debug("snapshot %s: %s", symbol, exc)
		bars = await self._fetch(symbol, "1m", self.clock() - 5 * DAY, self.clock(), 1)
		if not bars:
			return None
		b = bars[0]
		return Quote(symbol=symbol, ts=b.ts, bid=b.close, bid_size=0.0, ask=b.close, ask_size=0.0)

	# -- subscriptions (reference counted over all clients and the simulated account) ------

	def add(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		for symbol in symbols:
			if quotes:
				self._quote_refs[symbol] = self._quote_refs.get(symbol, 0) + 1
			if bars:
				self._bar_refs[symbol] = self._bar_refs.get(symbol, 0) + 1
		self._sync()
		if self._stream is None and self.symbols:
			self._stream = asyncio.get_running_loop().create_task(self._stream_loop())

	def remove(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		for symbol in symbols:
			for wanted, refs in ((quotes, self._quote_refs), (bars, self._bar_refs)):
				if wanted and symbol in refs:
					refs[symbol] -= 1
					if refs[symbol] <= 0:
						del refs[symbol]
			if symbol not in self._bar_refs:
				self._forming.pop(symbol, None)
				self._completed.pop(symbol, None)
			if symbol not in self._quote_refs:
				self._quotes.pop(symbol, None)
			if symbol not in self._quote_refs and symbol not in self._bar_refs:
				self._last.pop(symbol, None)
		self._sync()

	def channels(self) -> set[str]:
		"""What the stream is to send: second and minute bars for bars; for quotes Massive's quotes (real-time) or
		the second bars (delayed: no quotes)."""
		out = {f"{ev}.{s}" for s in self._bar_refs for ev in ("A", "AM")}
		out |= {f"{'Q' if self.feed == 'realtime' else 'A'}.{s}" for s in self._quote_refs}
		return out

	def _sync(self) -> None:
		"""The stream's subscriptions as ``channels`` (once it is authenticated; then all of them at once)."""
		if not self._authenticated:
			return
		wanted = self.channels()
		new, gone = sorted(wanted - self._subscribed), sorted(self._subscribed - wanted)
		self._subscribed = wanted
		if new:
			self._send({"action": "subscribe", "params": ",".join(new)})
		if gone:
			self._send({"action": "unsubscribe", "params": ",".join(gone)})

	def _send(self, message: dict) -> None:
		ws = self._ws
		if ws is not None and not ws.closed:
			task = asyncio.get_running_loop().create_task(ws.send_str(msgspec.json.encode(message).decode()))
			self._tasks.add(task)
			task.add_done_callback(self._tasks.discard)

	# -- the stream ---------------------------------------------------------------------

	async def _stream_loop(self) -> None:
		wait = 1.0
		while not self._stopping:
			refused = False
			try:
				async with self._http().ws_connect(self.stream_url, heartbeat=20.0) as ws:
					self._ws = ws
					self._authenticated, self._subscribed = False, set()
					async for msg in ws:
						if msg.type != aiohttp.WSMsgType.TEXT:
							continue
						try:
							events = msgspec.json.decode(msg.data)
						except msgspec.DecodeError:
							continue
						for event in events if isinstance(events, list) else [events]:
							if not isinstance(event, dict):
								continue
							if event.get("ev") == "status":
								refused = await self._on_status(ws, event) or refused
							else:
								try:
									self.on_event(event)
								except Exception as exc:
									self.log.debug("stream event not understood: %s (%s)", event, exc)
						if refused:
							break
			except asyncio.CancelledError:
				raise
			except Exception as exc:
				self.log.warning("massive stream: %s", exc)
			self._ws = None
			if self._authenticated:                  # it was up: the next try soon
				wait = 1.0
			self._authenticated = False
			self._set_connected(False)
			if self._stopping:
				break
			# refused (the key, the plan, another connection with the key): not better in a second
			await asyncio.sleep(300.0 if refused else wait)
			wait = 1.0 if refused else min(wait * 2, 30.0)

	async def _on_status(self, ws: aiohttp.ClientWebSocketResponse, event: dict) -> bool:
		"""A status message; True: the stream refuses this key (or plan)."""
		status, message = event.get("status"), event.get("message") or ""
		if status == "connected":
			await ws.send_str(msgspec.json.encode({"action": "auth", "params": self.api_key}).decode())
		elif status == "auth_success":
			self._authenticated = True
			self._sync()
			self._set_connected(True)
		elif status in ("auth_failed", "auth_timeout", "max_connections"):
			self.log.warning("massive stream (%s) refused: %s %s", self.feed, status, message)
			return True
		elif status in ("error", "not_authorized"):
			self.log.warning("massive stream: %s", message or status)
		else:
			self.log.debug("massive stream: %s %s", status, message)
		return False

	def _set_connected(self, connected: bool) -> None:
		if connected != self.connected:
			self.connected = connected
			self.log.info("massive stream (%s) %s", self.feed, "connected" if connected else "disconnected")
			self.on_state()

	def on_event(self, event: dict, now: float | None = None) -> None:
		"""One of the stream's events: Q (a quote), A (a second bar), AM (a minute bar)."""
		ev, symbol = event.get("ev"), event.get("sym")
		if not symbol:
			return
		now = asyncio.get_running_loop().time() if now is None else now
		if ev == "Q":
			bid, ask = float(event.get("bp") or 0), float(event.get("ap") or 0)
			if bid > 0 and ask > 0:
				self._quote(Quote(symbol=symbol, ts=_at(event.get("t") or 0), bid=bid, bid_size=float(event.get("bs") or 0),
					ask=ask, ask_size=float(event.get("as") or 0)))
		elif ev == "A":
			o, h, l, c = (float(event[k]) for k in ("o", "h", "l", "c"))
			v = float(event.get("v") or 0)
			if self.feed != "realtime" or symbol not in self._last:
				self._quote(Quote(symbol=symbol, ts=_at(event.get("e") or event["s"]), bid=c, bid_size=0.0, ask=c,
					ask_size=0.0), send=self.feed != "realtime")
			if symbol not in self._bar_refs:
				return
			minute = _at(event["s"]).replace(second=0, microsecond=0)
			if minute <= self._completed.get(symbol, datetime.min.replace(tzinfo=timezone.utc)):
				return                               # its minute bar is out already
			f = self._forming.get(symbol)
			if f is None or minute > f.ts:
				if f is not None:
					self._finish(symbol, f)
				self._forming[symbol] = _Forming(minute, o, h, l, c, v, now)
			elif minute == f.ts:
				f.add(h, l, c, v, now)
		elif ev == "AM":
			if symbol not in self._bar_refs:
				return
			start = _at(event["s"]).replace(second=0, microsecond=0)
			if start > self._completed.get(symbol, datetime.min.replace(tzinfo=timezone.utc)):
				self._completed[symbol] = start
			f = self._forming.get(symbol)
			if f is not None and f.ts <= start:
				del self._forming[symbol]
			self.publish("bar", symbol, Bar(symbol=symbol, ts=start, open=float(event["o"]), high=float(event["h"]),
				low=float(event["l"]), close=float(event["c"]), volume=float(event.get("v") or 0), complete=True))

	def _quote(self, quote: Quote, send: bool = True) -> None:
		symbol = quote.symbol
		if symbol in self._quote_refs or symbol in self._bar_refs:
			self._last[symbol] = quote
		if send and symbol in self._quote_refs:
			self._quotes[symbol] = quote

	def _finish(self, symbol: str, f: _Forming) -> None:
		"""A forming minute is over: complete from its second bars unless its AM comes within ``complete_delay``."""
		async def later() -> None:
			await asyncio.sleep(self.complete_delay)
			if symbol in self._bar_refs and f.ts > self._completed.get(symbol, datetime.min.replace(tzinfo=timezone.utc)):
				self.publish("bar", symbol, f.bar(symbol, complete=True))
		task = asyncio.get_running_loop().create_task(later())
		self._tasks.add(task)
		task.add_done_callback(self._tasks.discard)

	async def _flush_loop(self) -> None:
		"""Quotes every ``quote_interval`` s (the newest per symbol), changed forming bars every ``bar_interval``
		s; a forming minute without a second bar for ``STALE`` s is over."""
		loop = asyncio.get_running_loop()
		next_quotes = next_bars = loop.time()
		while True:
			await asyncio.sleep(max(0.005, min(next_quotes, next_bars) - loop.time()))
			now = loop.time()
			if now >= next_quotes:
				next_quotes = now + self.quote_interval
				quotes, self._quotes = self._quotes, {}
				for symbol, q in quotes.items():
					self.publish("quote", symbol, q)
			if now >= next_bars:
				next_bars = now + self.bar_interval
				for symbol, f in list(self._forming.items()):
					if f.dirty:
						f.dirty = False
						self.publish("bar", symbol, f.bar(symbol))
					if now - f.touched > STALE:
						del self._forming[symbol]
						self._finish(symbol, f)


def snapshot_quote(symbol: str, ticker: dict) -> Quote | None:
	"""A snapshot's price as a quote: its last quote (p bid, P ask), else its last trade, else its minute's close."""
	lq, lt, minute = ticker.get("lastQuote") or {}, ticker.get("lastTrade") or {}, ticker.get("min") or {}
	bid, ask = float(lq.get("p") or 0), float(lq.get("P") or 0)
	if bid > 0 and ask > 0:
		return Quote(symbol=symbol, ts=_ns(lq.get("t")), bid=bid, bid_size=float(lq.get("s") or 0), ask=ask,
			ask_size=float(lq.get("S") or 0))
	price, ts = float(lt.get("p") or 0), _ns(lt.get("t"))
	if not price > 0:
		price, ts = float(minute.get("c") or 0), _at(minute.get("t") or 0) if minute.get("t") else _ns(None)
	if not price > 0:
		return None
	return Quote(symbol=symbol, ts=ts, bid=price, bid_size=0.0, ask=price, ask_size=0.0)


def massive_snapshot(ticker: dict) -> SnapshotData | None:
	"""A full-market snapshot's ticker as the protocol's: last = its last trade, else its minute's or day's close;
	None: no price."""
	symbol = ticker.get("ticker")
	day, prev = ticker.get("day") or {}, ticker.get("prevDay") or {}
	lt, minute = ticker.get("lastTrade") or {}, ticker.get("min") or {}
	last = float(lt.get("p") or minute.get("c") or day.get("c") or 0)
	if not symbol or not last > 0:
		return None
	ts = _ns(lt.get("t")) if lt.get("t") else _ns(ticker.get("updated"))
	return SnapshotData(symbol=symbol, ts=ts, last=last, prev_close=float(prev.get("c") or 0),
		open=float(day.get("o") or 0), high=float(day.get("h") or 0), low=float(day.get("l") or 0),
		volume=float(day.get("v") or 0), prev_volume=float(prev.get("v") or 0))


def _ns(value: Any) -> datetime:
	"""A snapshot's nanosecond time (now when there is none)."""
	if not value:
		return datetime.now(timezone.utc)
	return datetime.fromtimestamp(int(value) / 1e9, timezone.utc)
