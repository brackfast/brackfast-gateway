"""Market data for the clients: historical bars, live 1m bars and quotes.

Live bars: the forming minute is built from trades and sent at most every ``bar_interval``
seconds while it changes; Alpaca's own minute bar (shortly after the minute) is sent as the
complete bar and replaces it, its corrections (updated bars) are sent again as complete bars.
A symbol's first bars subscription also fetches the running minute's earlier trades (``_fill``): before, a chart
opened mid-minute showed that minute from its first trade after the subscription (a gap from the previous close,
too short a range) until Alpaca's bar replaced it.
Quotes are sent at most every ``quote_interval`` seconds per symbol (the newest one).
History comes through the bar cache when there is one (``barcache.py``): Alpaca is asked only for what is missing.
A screener's data (GetAssets, GetSnapshots): Alpaca's active US equities that trade (kept ASSETS_KEEP; each one's
kind from Nasdaq Trader's symbol directory, ``kinds.py``: Alpaca does not say whether it is an ETF), and its
snapshots, SNAPSHOT_CHUNK symbols a request (the whole market: every asset's). Outside the regular session each
snapshot gets that session's last close (``SnapshotData.close``, the extended hours' change is measured against
it), and its sector and industry from SEC EDGAR (``sectors.py``, filled in the background, kept on disk; feature
"sectors"; the gateway asks its assets itself after the start and every WARM_EVERY, so the sectors are read
without a client asking: ``_warm_loop``): Alpaca's docs do not say whether a daily bar is the regular session's, so it is the close of the last minute
bar up to the session's end as Alpaca's calendar has it (16:00, a half day's 13:00); kept per session.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import Any, Awaitable, Callable
from zoneinfo import ZoneInfo

from . import kinds
from .sectors import Sectors
from ..alpaca import (
	Bar as AlpacaBar, BarsParams, GetAssetsParams, Quote as AlpacaQuote, Snapshot, Trade, TradeData, TradesParams, UpdatedBar,
)
from ..protocol import AssetData, Bar, BarData, Bars, GetBars, NewsItem, Quote, SnapshotData
from .barcache import BarCache

TIMEFRAMES = {
	"1m": ("1Min", timedelta(minutes=1)),
	"2m": ("2Min", timedelta(minutes=2)),
	"5m": ("5Min", timedelta(minutes=5)),
	"15m": ("15Min", timedelta(minutes=15)),
	"30m": ("30Min", timedelta(minutes=30)),
	"1h": ("1Hour", timedelta(hours=1)),
	"1D": ("1Day", timedelta(days=1)),
	"1W": ("1Week", timedelta(weeks=1)),
	"1M": ("1Month", timedelta(days=31)),
}

MAX_BARS = 50_000
SNAPSHOT_CHUNK = 200             # symbols per snapshot request (they go into the URL)
SNAPSHOT_REQUESTS = 4            # snapshot requests at a time
ASSETS_KEEP = timedelta(hours=12)    # the list of assets is asked again after this
WARM_DELAY = 5.0                 # s after the start: the assets asked by the gateway itself (_warm_loop)
WARM_EVERY = 6 * 3600.0          # s: and again this often, so the sectors are read without a client asking
WARM_TICK = 30 * 60.0            # s: the SEC asked for new earnings reports this often (sectors.EARN_SCAN) in between
WARM_RETRY = 300.0               # s: after the assets failed
NEW_YORK = ZoneInfo("America/New_York")
PREMARKET_START = dtime(4, 0)          # New York: when the pre-market begins
PREMARKET_FRESH = timedelta(seconds=30)  # during the pre-market a symbol's volume so far is asked again after this
CLOSE_LOOKBACK = timedelta(minutes=30)   # a symbol's regular close: its last minute bar this long before the end at most
WIDE = 0.01                      # latest_quote: a spread above 1 % of the price is no market


def lookback(timeframe: str, limit: int) -> timedelta:
	"""How far back ``limit`` bars reach at most: trading hours are a fraction of the day
	(16 of 24 h with extended hours), plus weekends and holidays."""
	step = TIMEFRAMES[timeframe][1]
	if step < timedelta(days=1):
		return max(step * limit * 3, timedelta(days=5))
	return step * limit * 1.6 + timedelta(days=7)


# Trade conditions that do not set a bar's open, high, low or close (the consolidated tape's rules, as Alpaca builds
# its minute bars): odd lot (I), average price (W, B), derivatively priced (4), qualified contingent (7, V), sold
# out of sequence (Z, U), cash (C), next day (N), seller (R), price variation (H), prior reference price (P),
# official open / close (Q, M), corrected close (9). Their volume counts. Checked against Alpaca's 1m bars (NVDA,
# 2026-11-19): without them the trades give the bars' open, high, low and close exactly, all trades their volume;
# with them, odd lots at old prices and derivatively priced trades drew wicks into the forming bar.
UNPRICED = frozenset("IWB47VZUCNRHPQM9")


FILL_DELAY = 1.0                 # s after the subscription before the minute's earlier trades are fetched: the stream
                                 # runs by then, so the fetched ones and the streamed ones overlap instead of leaving a gap
FILL_PAGES = 20                  # pages of 10,000 trades at most (NVDA: about 60,000 a minute in the morning, 3 s)


def priced(t: TradeData) -> bool:
	return not UNPRICED.intersection(t.conditions)


class _Forming:
	"""The forming minute from the trades: open / high / low / close from the priced ones (None until the first),
	the volume from all."""
	__slots__ = ("ts", "open", "high", "low", "close", "volume", "dirty")

	def __init__(self, ts: datetime) -> None:
		self.ts = ts
		self.open = self.high = self.low = self.close = None
		self.volume = 0.0
		self.dirty = False

	def add(self, t: TradeData) -> None:
		self.volume += t.size
		if priced(t):
			if self.open is None:
				self.open = self.high = self.low = t.price
			else:
				self.high = max(self.high, t.price)
				self.low = min(self.low, t.price)
			self.close = t.price
		self.dirty = self.open is not None           # nothing to send before the first priced trade


def _minute(ts: datetime) -> datetime:
	return ts.replace(second=0, microsecond=0)


def short_state(asset) -> str:
	"""AssetData.short from Alpaca's asset: "easy" (shortable and easy to borrow: what Alpaca shorts), "hard"
	(shortable, hard to borrow), "no"."""
	if not asset.shortable:
		return "no"
	return "easy" if asset.easy_to_borrow else "hard"


def snapshot_data(symbol: str, snap: Snapshot) -> SnapshotData | None:
	"""Alpaca's snapshot as the protocol's: last = the latest trade (else the day's close); None: no price."""
	day, prev, trade = snap.daily_bar, snap.prev_daily_bar, snap.latest_trade
	last = trade.price if trade is not None else day.close if day is not None else 0.0
	ts = trade.timestamp if trade is not None else day.timestamp if day is not None else None
	if not last or ts is None:
		return None
	return SnapshotData(symbol=symbol, ts=ts, last=last, prev_close=prev.close if prev is not None else 0.0,
		open=day.open if day is not None else 0.0, high=day.high if day is not None else 0.0,
		low=day.low if day is not None else 0.0, volume=day.volume if day is not None else 0.0,
		prev_volume=prev.volume if prev is not None else 0.0)


class MarketRelay:
	provider = "Alpaca"
	features = ("assets", "snapshots", "market_snapshot", "news", "news_range", "bars_many", "sectors", "earnings")    # Welcome.features: what a screener can ask

	def __init__(self, alpaca: Any, *, publish: Callable[[str, str, Any], None], log: logging.Logger | None = None,
			bar_interval: float = 0.25, quote_interval: float = 0.1, fill_delay: float = FILL_DELAY,
			clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc), cache: BarCache | None = None,
			directory: Callable[..., Awaitable[dict[str, str]]] = kinds.directory, sectors: Sectors | None = None) -> None:
		self.alpaca = alpaca
		self.sectors = sectors if sectors is not None else Sectors(None, enabled=False)   # (None: none known)
		self.directory = directory                # the assets' kinds: (get, log) -> symbol -> kind (tests: a stub)
		self.cache = cache                        # historical bars kept on disk; None: every request goes to Alpaca
		# the data source's name: the cache's file. Each feed has its own (their bars differ)
		self.feed = getattr(alpaca, "stock_feed", "") or "iex"
		self.source = f"alpaca-{self.feed}"
		# Welcome.features; "iex_volume" (2026-12-14): the volumes are the IEX exchange's only (the free plan), a few
		# percent of the market's, so a screener lowers its volume thresholds
		self.features = MarketRelay.features + (("iex_volume",) if self.feed == "iex" else ())
		self.on_state: Callable[[], None] = lambda: None     # the stream connected / disconnected (the gateway sets it)
		self.publish = publish                    # (kind "bar" / "quote", symbol, message)
		self.log = log or logging.getLogger("brackfast_gateway.market")
		self.bar_interval = bar_interval
		self.quote_interval = quote_interval
		self._quote_refs: dict[str, int] = {}
		self._bar_refs: dict[str, int] = {}
		self._forming: dict[str, _Forming] = {}
		self._complete: dict[str, datetime] = {}      # per symbol: the newest minute Alpaca sent its bar for
		self.fill_delay = fill_delay
		self.clock = clock
		self._filling: dict[str, list[Trade]] = {}    # symbol -> its streamed trades while the minute's earlier ones load
		self._fills: set[asyncio.Task] = set()
		self._quotes: dict[str, AlpacaQuote] = {}     # newest quote not sent yet
		self._names: dict[str, str] = {}              # symbol -> the asset's name (Bars.name), asked once
		self._assets: tuple[datetime, list[AssetData]] | None = None     # GetAssets: (when asked, the list)
		self._sectored: tuple[int, list[AssetData], list[AssetData]] | None = None   # (sectors' version, list, with them)
		self._calendar: tuple[date, list[tuple[datetime, datetime]]] | None = None   # (asked on, sessions' open / close)
		self._closes: dict[datetime, dict[str, float]] = {}     # a session's end -> its symbols' regular closes
		# a pre-market's start -> symbol -> (when asked, its volume, final: asked after the open)
		self._premarket: dict[datetime, dict[str, tuple[datetime, float, bool]]] = {}
		self._started = False
		self._flusher: asyncio.Task | None = None
		self._warmer: asyncio.Task | None = None      # _warm_loop (only with a sectors source that asks)
		stocks = alpaca.stocks
		stocks.on(Trade, self._on_trade)
		stocks.on(AlpacaQuote, self._on_quote)
		stocks.on(AlpacaBar, self._on_bar)
		stocks.on(UpdatedBar, self._on_bar)
		stocks.on_ready(lambda _m: self.on_state())
		stocks.on_disconnected(lambda _m: self.on_state())

	@property
	def connected(self) -> bool:
		return self.alpaca.stocks.is_ready

	@property
	def symbols(self) -> int:
		"""How many symbols the clients have subscribed (quotes or bars)."""
		return len(self._quote_refs.keys() | self._bar_refs.keys())

	async def start(self) -> None:
		self._flusher = asyncio.get_running_loop().create_task(self._flush_loop())
		if self.sectors.enabled:
			self._warmer = asyncio.get_running_loop().create_task(self._warm_loop())

	async def _warm_loop(self, delay: float = WARM_DELAY) -> None:
		"""The assets asked by the gateway itself (asked for 2026-12-04: the sectors read from the SEC at the first
		start, not only once a client asks): WARM_DELAY after the start, then every WARM_EVERY (the assets are asked
		of Alpaca again after ASSETS_KEEP; new companies and those older than COMPANY_KEEP go to the SEC); every WARM_TICK
		in between, so new earnings reports are looked for (the assets then kept, nothing asked of Alpaca)."""
		await asyncio.sleep(delay)
		logged = -WARM_EVERY
		while True:
			try:
				assets = await self.get_assets()
				if not self.sectors.busy and asyncio.get_running_loop().time() - logged >= WARM_EVERY:   # (reading: its own lines)
					self.log.info("sectors: up to date, %s", self.sectors.summary([a.symbol for a in assets if a.kind != "etf"]))
					logged = asyncio.get_running_loop().time()
				wait = WARM_TICK
			except asyncio.CancelledError:
				raise
			except Exception as exc:
				self.log.warning("assets at start failed: %s (asked again in %.0f min)", exc, WARM_RETRY / 60)
				wait = WARM_RETRY
			await asyncio.sleep(wait)

	async def stop(self) -> None:
		if self._flusher is not None:
			self._flusher.cancel()
		if self._warmer is not None:
			self._warmer.cancel()
		for task in list(self._fills):
			task.cancel()
		if self._started:
			await self.alpaca.stocks.stop()
		if self.cache is not None:
			self.cache.close()

	# -- historical ---------------------------------------------------------------

	async def get_bars(self, req: GetBars) -> Bars:
		if req.timeframe not in TIMEFRAMES:
			return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=[],
				text=f"unknown timeframe {req.timeframe!r}; one of {', '.join(TIMEFRAMES)}")
		limit = max(1, min(req.limit, MAX_BARS))
		end = req.end or datetime.now(timezone.utc)
		start = req.start or end - lookback(req.timeframe, limit)
		fetch = lambda lo, hi, n: self._fetch(req.symbol, req.timeframe, lo, hi, n)
		try:
			if self.cache is None or not self.cache.enabled:
				rows = await fetch(start, end, limit)
			else:
				step = TIMEFRAMES[req.timeframe][1]  # Alpaca's intraday bars start at multiples of it (UTC)
				rows = await self.cache.get(self.source, req.symbol, req.timeframe, step, start, end, limit, fetch,
					aligned=step < timedelta(days=1))
		except Exception as exc:
			self.log.warning("bars %s %s failed: %s", req.symbol, req.timeframe, exc)
			return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=[], text=str(exc))
		rows.reverse()
		return Bars(request_id=req.request_id, symbol=req.symbol, timeframe=req.timeframe, bars=rows,
			name=await self.name(req.symbol))

	async def _fetch(self, symbol: str, timeframe: str, start: datetime, end: datetime, limit: int) -> list[BarData]:
		"""From Alpaca: the newest ``limit`` bars with start <= ts <= end, newest first."""
		params = BarsParams(symbols=[symbol], timeframe=TIMEFRAMES[timeframe][0], start=start, end=end, sort="desc",
			limit=min(limit, 10_000))
		rows: list[BarData] = []
		async for page in self.alpaca.data.iter_bars(params):
			for b in (page.data or {}).get(symbol, ()):
				rows.append(BarData(b.timestamp, b.open, b.high, b.low, b.close, b.volume))
			if len(rows) >= limit:
				break
		return rows[:limit]

	async def get_bars_many(self, symbols: list[str], timeframe: str, start: datetime, end: datetime | None) -> dict[str, list[BarData]]:
		"""Many symbols' bars from ``start`` to ``end`` (None: now) in one of Alpaca's multi-symbol requests (its
		pages of 10,000 bars across the symbols), oldest first; a symbol without bars is left out. Not through the
		bar cache: a screen's whole-market daily bars, kept by the client."""
		params = BarsParams(symbols=symbols, timeframe=TIMEFRAMES[timeframe][0], start=start,
			end=end or datetime.now(timezone.utc), sort="asc", limit=10_000)
		found = await self.alpaca.data.get_bars(params)
		return {symbol: [BarData(b.timestamp, b.open, b.high, b.low, b.close, b.volume) for b in rows]
			for symbol, rows in found.items() if rows}

	async def name(self, symbol: str) -> str:
		"""The asset's name from Alpaca (once per symbol); "" when Alpaca has none or is not reached (asked again)."""
		if symbol not in self._names:
			try:
				self._names[symbol] = (await self.alpaca.trading.get_asset(symbol)).name or ""
			except Exception as exc:
				self.log.info("asset %s: %s", symbol, exc)
				return ""
		return self._names[symbol]

	async def latest_quote(self, symbol: str) -> Quote | None:
		"""The newest quote, asked from Alpaca (the stream sends one only when it changes); None: there is none."""
		q = (await self.alpaca.data.get_latest_quotes(symbol)).get(symbol)
		if q is None:
			return None
		if not (q.bid_price > 0 and q.ask_price > 0) or q.ask_price - q.bid_price > WIDE * q.ask_price:
			# no real market in it (a closed market's last quote: SPY 693.63 / 736.61 on IEX, 2026-11-25 at night):
			# the last trade's price as bid and ask
			t = (await self.alpaca.data.get_latest_trades(symbol)).get(symbol)
			if t is not None:
				return Quote(symbol=symbol, ts=t.timestamp, bid=t.price, bid_size=0.0, ask=t.price, ask_size=0.0)
		return Quote(symbol=symbol, ts=q.timestamp, bid=q.bid_price, bid_size=q.bid_size, ask=q.ask_price,
			ask_size=q.ask_size)

	# -- a screener's data --------------------------------------------------------

	async def get_assets(self) -> list[AssetData]:
		"""The active US equities that trade (not OTC), by symbol, each with its kind (``kinds.py``: Nasdaq Trader's
		directory, else from the name) and its sector and industry as far as known (``sectors.py``); kept ASSETS_KEEP."""
		now = self.clock()
		if self._assets is None or now - self._assets[0] >= ASSETS_KEEP:
			await self._ask_assets(now)
		assets = self._assets[1]
		self.sectors.want([a.symbol for a in assets if a.kind != "etf"])
		return self._with_sectors(assets)

	def _with_sectors(self, assets: list[AssetData]) -> list[AssetData]:
		"""The list with each asset's sector and industry as ``sectors`` knows them now (made again when it learnt more)."""
		version = self.sectors.version
		if self._sectored is None or self._sectored[0] != version or self._sectored[1] is not assets:
			out = []
			for a in assets:
				sector, industry = self.sectors.of(a.symbol)
				out.append(AssetData(a.symbol, a.name, a.exchange, a.short, a.kind, sector, industry) if sector else a)
			self._sectored = (version, assets, out)
		return self._sectored[2]

	async def _ask_assets(self, now: datetime) -> None:
		rows, listed = await asyncio.gather(
			self.alpaca.trading.get_assets(GetAssetsParams(status="active", asset_class="us_equity")),
			self.directory(lambda url: kinds.http_text(url), self.log))
		if not listed:
			self.log.warning("asset kinds: Nasdaq Trader's directory not read, the kinds from the names alone")
		assets = sorted((AssetData(symbol=a.symbol, name=a.name or "", exchange=a.exchange or "", short=short_state(a),
			kind=listed.get(a.symbol) or kinds.from_name(a.name or "")) for a in rows
			if a.tradable and (a.exchange or "") != "OTC"), key=lambda a: a.symbol)
		for a in assets:
			self._names.setdefault(a.symbol, a.name)
		self._assets = (now, assets)

	async def get_snapshots(self, symbols: list[str]) -> tuple[list[SnapshotData], str]:
		"""The symbols' snapshots (none: every asset's), and how old they are: the feed's ("delayed_sip": 15
		minutes, else real-time)."""
		listed = bool(symbols)                        # given symbols (a watchlist): also their pre-market volume
		if not symbols:
			symbols = [a.symbol for a in await self.get_assets()]
		gate = asyncio.Semaphore(SNAPSHOT_REQUESTS)

		async def chunk(part: list[str]) -> dict[str, Snapshot]:
			async with gate:
				return await self.alpaca.data.get_snapshots(part)

		parts = [symbols[k:k + SNAPSHOT_CHUNK] for k in range(0, len(symbols), SNAPSHOT_CHUNK)]
		out: list[SnapshotData] = []
		days: dict[str, tuple[datetime, float]] = {}  # symbol -> its daily bar (start, close)
		for found in await asyncio.gather(*(chunk(p) for p in parts)):
			for symbol, snap in sorted(found.items()):
				data = snapshot_data(symbol, snap) if snap is not None else None
				if data is not None:
					out.append(data)
					if snap.daily_bar is not None and snap.daily_bar.close:
						days[symbol] = (snap.daily_bar.timestamp, snap.daily_bar.close)
		end = None
		try:
			closes = await self.regular_closes([d.symbol for d in out], days)
			end = await self.last_session_end() if closes else None    # (the calendar: kept, not asked again)
		except Exception as exc:                     # the change of the day stays; only the extended hours' is missing
			self.log.info("regular closes: %s", exc)
			closes = {}
		for d in out:
			d.close = closes.get(d.symbol, 0.0)
			d.close_time = end if d.close else None   # when that close was: the session's end
		if listed:
			try:
				volumes = await self.premarket_volumes([d.symbol for d in out])
			except Exception as exc:                 # only the pre-market volume is missing
				self.log.info("pre-market volumes: %s", exc)
				volumes = {}
			for d in out:
				d.premarket_volume = volumes.get(d.symbol, 0.0)
		return out, ("delayed" if self.feed == "delayed_sip" else "realtime")

	async def get_news(self, symbols: list[str], limit: int = 50, start: datetime | None = None,
			end: datetime | None = None) -> list[NewsItem]:
		"""The newest stories about ``symbols`` (Alpaca's news; from ``start`` on, up to ``end``), newest first."""
		found = await self.alpaca.data.get_news(symbols, limit=limit, start=start, end=end)
		return [NewsItem(id=str(n.id), time=n.created_at, headline=n.headline, source=n.source, symbols=list(n.symbols),
			summary=n.summary, url=n.url) for n in found]

	async def last_session_end(self) -> datetime | None:
		"""Outside the regular session: when the last one ended (Alpaca's calendar: half days end earlier); None:
		in a session now, or no session in the last ten days."""
		now = self.clock()
		for opens, ends in reversed(await self._sessions()):
			if opens <= now < ends:
				return None
			if ends <= now:
				return ends
		return None

	async def _sessions(self) -> list[tuple[datetime, datetime]]:
		"""The last ten days' sessions (open, close) from Alpaca's calendar, asked once a day."""
		now = self.clock()
		today = now.astimezone(NEW_YORK).date()
		if self._calendar is None or self._calendar[0] != today:
			days = await self.alpaca.trading.get_calendar(today - timedelta(days=10), today)
			sessions = []
			for d in days:
				day = d.date if isinstance(d.date, date) else date.fromisoformat(str(d.date))
				opens = datetime.combine(day, dtime.fromisoformat(d.open), NEW_YORK).astimezone(timezone.utc)
				ends = datetime.combine(day, dtime.fromisoformat(d.close), NEW_YORK).astimezone(timezone.utc)
				sessions.append((opens, ends))
			self._calendar = (today, sorted(sessions))
		return self._calendar[1]

	async def premarket_volumes(self, symbols: list[str]) -> dict[str, float]:
		"""Each symbol's pre-market volume (4:00 to the open, New York) of the latest trading day whose pre-market has
		begun, from 30 minute bars: during it the volume so far (asked again after PREMARKET_FRESH), after the open
		the whole pre-market's (kept for the day). {}: no such day in the last ten days."""
		now = self.clock()
		day = None
		for opens, _ends in reversed(await self._sessions()):
			start = datetime.combine(opens.astimezone(NEW_YORK).date(), PREMARKET_START, NEW_YORK).astimezone(timezone.utc)
			if start <= now:
				day = (start, opens)
				break
		if day is None or not symbols:
			return {}
		start, opens = day
		end, final = min(now, opens), now >= opens
		book = self._premarket.setdefault(start, {})
		for old in [k for k in self._premarket if k != start]:
			del self._premarket[old]
		missing = [s for s in symbols if s not in book or (not book[s][2] and now - book[s][0] >= PREMARKET_FRESH)]
		for k in range(0, len(missing), SNAPSHOT_CHUNK):
			part = missing[k:k + SNAPSHOT_CHUNK]
			found = dict.fromkeys(part, 0.0)
			if end > start:
				params = BarsParams(symbols=part, timeframe="30Min", start=start, end=end - timedelta(seconds=1),
					limit=10_000)
				async for page in self.alpaca.data.iter_bars(params):
					for symbol, bars in (page.data or {}).items():
						found[symbol] = found.get(symbol, 0.0) + sum(float(b.volume) for b in bars)
			for symbol, volume in found.items():
				book[symbol] = (now, volume, final)
		return {s: book[s][1] for s in symbols if s in book and book[s][1]}

	async def regular_closes(self, symbols: list[str], days: dict[str, tuple[datetime, float]] | None = None
			) -> dict[str, float]:
		"""Outside the regular session: each symbol's close at the last session's end; {} during a session. The
		official close: the daily bar's close when the snapshot's daily bar is that session's (``days``: symbol ->
		its start, close; extended hours' trades do not move it, the closing auction is in it), else the last minute
		bar within CLOSE_LOOKBACK before the end (asked; that misses the closing auction, printed at the end itself:
		MU on 27 Nov 2026, 645.76 against the official 646.95, so the change of the day was off; 2026-11-30). Kept
		per session: asked once per symbol."""
		end = await self.last_session_end()
		if end is None or not symbols:
			return {}
		known = self._closes.setdefault(end, {})
		for old in [e for e in self._closes if e != end]:
			del self._closes[old]
		session_day = end.astimezone(NEW_YORK).date()
		for symbol, (start, close) in (days or {}).items():
			if start.astimezone(NEW_YORK).date() == session_day:
				known[symbol] = close                    # (newer than a minute bar's: replaces it)
		missing = [s for s in symbols if s not in known]
		for k in range(0, len(missing), SNAPSHOT_CHUNK):
			part = missing[k:k + SNAPSHOT_CHUNK]
			params = BarsParams(symbols=part, timeframe="1Min", start=end - CLOSE_LOOKBACK, end=end - timedelta(seconds=1),
				limit=10_000)
			async for page in self.alpaca.data.iter_bars(params):
				for symbol, bars in (page.data or {}).items():
					for b in bars:                       # oldest first: the last one is the close
						known[symbol] = b.close
			for symbol in part:
				known.setdefault(symbol, 0.0)            # no trade in the last minutes: not known
		return {s: known[s] for s in symbols if known.get(s)}

	async def check(self) -> None:
		"""The keys work (raises otherwise): asked when no account at Alpaca is used, which would show it."""
		await self.alpaca.trading.get_account()

	# -- subscriptions (reference counted over all clients and the simulated account) --------------------------

	def add(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		stocks = self.alpaca.stocks
		for symbol in symbols:
			if quotes and self._ref(self._quote_refs, symbol, 1) == 1:
				stocks.subscribe("quotes", symbol)
			if bars and self._ref(self._bar_refs, symbol, 1) == 1:
				stocks.subscribe("trades", symbol)
				stocks.subscribe("bars", symbol)
				stocks.subscribe("updatedBars", symbol)
				streamed: list[Trade] = []
				self._filling[symbol] = streamed
				task = asyncio.get_running_loop().create_task(self._fill(symbol, streamed))
				self._fills.add(task)
				task.add_done_callback(self._fills.discard)
		if not self._started and (self._quote_refs or self._bar_refs):
			self._started = True
			asyncio.get_running_loop().create_task(self._start_stream())

	def remove(self, symbols: list[str], *, quotes: bool, bars: bool) -> None:
		stocks = self.alpaca.stocks
		for symbol in symbols:
			if quotes and self._ref(self._quote_refs, symbol, -1) == 0:
				stocks.unsubscribe("quotes", symbol)
				self._quotes.pop(symbol, None)
			if bars and self._ref(self._bar_refs, symbol, -1) == 0:
				stocks.unsubscribe("trades", symbol)
				stocks.unsubscribe("bars", symbol)
				stocks.unsubscribe("updatedBars", symbol)
				self._forming.pop(symbol, None)
				self._complete.pop(symbol, None)
				self._filling.pop(symbol, None)

	@staticmethod
	def _ref(refs: dict[str, int], symbol: str, delta: int) -> int:
		n = refs.get(symbol, 0) + delta
		if n > 0:
			refs[symbol] = n
		else:
			refs.pop(symbol, None)
			n = 0
		return n

	async def _start_stream(self) -> None:
		try:
			await self.alpaca.stocks.start()
		except Exception as exc:
			self.log.error("market data stream: %s", exc)

	# -- stream ---------------------------------------------------------------------

	def _on_trade(self, t: Trade) -> None:
		if t.symbol not in self._bar_refs:
			return
		minute = _minute(t.timestamp)
		done = self._complete.get(t.symbol)
		if done is not None and minute <= done:
			return                       # the official bar is out: it (or its correction) has this trade
		f = self._forming.get(t.symbol)
		if f is None or minute > f.ts:
			f = self._forming[t.symbol] = _Forming(minute)
		elif minute < f.ts:
			return                       # late trade of a finished minute: the official bar has it
		f.add(t)
		streamed = self._filling.get(t.symbol)
		if streamed is not None:
			streamed.append(t)

	async def _fill(self, symbol: str, streamed: list[Trade]) -> None:
		"""The running minute's trades before the subscription, from Alpaca's trades API: the forming bar is built
		again from them and the trades streamed meanwhile (each once: the two overlap by ``fill_delay``), so a chart
		opened mid-minute gets that minute's open, high and low. Nothing when the minute is over by then (Alpaca's
		bar has it) or the symbol is no longer subscribed."""
		try:
			await asyncio.sleep(self.fill_delay)
			now = self.clock()
			minute = _minute(now)
			try:
				fetched = await self.alpaca.data.get_trades(TradesParams(symbols=[symbol], start=minute, end=now,
					limit=10_000, sort="asc"), max_pages=FILL_PAGES)
			except Exception as exc:
				self.log.info("trades %s since %s: %s", symbol, minute.strftime("%H:%M"), exc)
				return
			if symbol not in self._bar_refs or self._filling.get(symbol) is not streamed:
				return
			done = self._complete.get(symbol)
			f = self._forming.get(symbol)
			if (done is not None and done >= minute) or (f is not None and f.ts != minute):
				return                       # the minute is over: Alpaca's bar (or the next minute's trades) took over
			seen: set[tuple] = set()
			bar = _Forming(minute)
			# sorted keeps the order of equal times: the fetched ones (in Alpaca's order) before the streamed ones
			for t in sorted([*fetched.get(symbol, ()), *streamed], key=lambda t: t.timestamp):
				key = (t.timestamp, t.id, t.exchange, t.price, t.size)
				if _minute(t.timestamp) != minute or key in seen:
					continue
				seen.add(key)
				bar.add(t)
			if bar.volume:
				self._forming[symbol] = bar
		finally:
			if self._filling.get(symbol) is streamed:
				del self._filling[symbol]

	def _on_quote(self, q: AlpacaQuote) -> None:
		if q.symbol in self._quote_refs:
			self._quotes[q.symbol] = q

	def _on_bar(self, b: AlpacaBar | UpdatedBar) -> None:
		if b.symbol not in self._bar_refs:
			return
		f = self._forming.get(b.symbol)
		if f is not None and f.ts <= b.timestamp:
			del self._forming[b.symbol]  # the official bar replaces what the trades built
		done = self._complete.get(b.symbol)
		if done is None or b.timestamp > done:
			self._complete[b.symbol] = b.timestamp      # later trades of this minute start no forming bar again
		self.publish("bar", b.symbol, Bar(symbol=b.symbol, ts=b.timestamp, open=b.open, high=b.high, low=b.low,
			close=b.close, volume=b.volume, complete=True))

	async def _flush_loop(self) -> None:
		"""Quotes every ``quote_interval`` s (the newest per symbol), changed forming bars every
		``bar_interval`` s; each on its own clock."""
		loop = asyncio.get_running_loop()
		next_quotes = next_bars = loop.time()
		while True:
			await asyncio.sleep(max(0.005, min(next_quotes, next_bars) - loop.time()))
			now = loop.time()
			send_quotes, send_bars = now >= next_quotes, now >= next_bars
			if send_quotes:
				next_quotes = now + self.quote_interval
			if send_bars:
				next_bars = now + self.bar_interval
			if send_quotes and self._quotes:
				quotes, self._quotes = self._quotes, {}
				for symbol, q in quotes.items():
					self.publish("quote", symbol, Quote(symbol=symbol, ts=q.timestamp, bid=q.bid_price,
						bid_size=q.bid_size, ask=q.ask_price, ask_size=q.ask_size))
			if send_bars:
				for symbol, f in self._forming.items():
					if f.dirty:
						f.dirty = False
						self.publish("bar", symbol, Bar(symbol=symbol, ts=f.ts, open=f.open, high=f.high, low=f.low,
							close=f.close, volume=f.volume))
