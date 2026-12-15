"""A screener's data on Interactive Brokers (``IBMarket``'s features "assets", "sectors", "snapshots" and "scanner";
2026-12-07). IB has no list of assets and no snapshot of many symbols at once, so:

- **The assets**: Nasdaq Trader's symbol directory (``kinds.listing``: every listed US security, its name, exchange
  and kind, renewed each night), with each company's sector from SEC EDGAR (``sectors.py``), as with Alpaca. No IB
  request. Symbols IB and the protocol cannot write (Nasdaq's "ABR$D" for a preferred share) are left out.
- **Snapshots of a watchlist** (SNAPSHOTS_MAX symbols a request at most; no "market_snapshot"): a market data line per
  symbol (``ibkrio.DayLine``). ``LinePool`` keeps up to HOLD of them open while they are asked for (a watchlist, a
  screen's live refresh, the charts' panel every 10 s): IB streams their numbers on, so asking again costs no request.
  A symbol beyond that gets a line held until its numbers came (0.5 - 1 s) and closed. AT_ONCE lines are being opened
  at a time, RATE a second at most; a line not asked for in IDLE is closed.
- **The previous day's volume and the regular close** (``SnapshotData.prev_volume``, ``close``): IB's market data
  has neither, so they come from each symbol's daily bars of the regular session through the bar cache
  (``day_numbers``), asked once per symbol and part of the day (pre-market, session, after hours).

Why not the whole market (2026-12-07, IB Gateway paper): a request per symbol is about 20 a second, so the 5,300 stocks
took some 5 minutes; but twice IB Gateway stopped answering any data request (every client, a new one too, its farms
"OK") after some 13,400 and 13,700 requests of one connection (the snapshots and the daily bars), until it was
restarted. So the gateway asks IB as little as it can: held lines, the daily bars once per part of the day, no
market-wide snapshot. ``LinePool.opened`` counts the lines opened (logged every LOG_EVERY).

- **IB's market scanner** ("scanner", GetScan): IB ranks the US stocks on its own servers (a scan code such as
  "TOP_PERC_GAIN", filters as price, volume, market cap) and sends 50 at most: a universe of the whole market for one
  request (about 1 s). ``scan_request`` checks the code and keeps only the filters of SCAN_FILTERS.

IB's own numbers (seen on IB Gateway paper before the open, 2026-12-07): the last trade (pre-market trades too), the
previous session's close (the close tick), today's volume in shares (pre-market too); no open, high or low before
the open (0.0: not known). No pre-market volume of its own, so (2026-12-14) ``SnapshotData.premarket_volume`` is made
here: during the pre-market today's volume of the line itself (all of it is pre-market then, no request); else that
pre-market's 30 minute bars of all hours, 4:00 - 9:30 New York, added up (``premarket_from_bars``): one request per
symbol and day through the bar cache, kept for the day (``premarket_day``: today from 4:00 on a weekday, else the
last session's day).
"""
from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import OrderedDict
from datetime import date, datetime, time as dtime, timezone
from typing import Any, Awaitable, Callable, NamedTuple
from zoneinfo import ZoneInfo

from ..ibkrio.errors import IBKRError

log = logging.getLogger("brackfast_gateway.ib")

SCAN_CODE = re.compile(r"^[A-Z0-9_]{2,40}$")      # IB's scan codes ("TOP_PERC_GAIN"; it refuses unknown ones, 162)
SCAN_FILTERS = ("priceAbove", "priceBelow", "volumeAbove", "avgVolumeAbove", "marketCapAbove1e6", "marketCapBelow1e6",
	"changePercAbove", "changePercBelow")         # IB's filter tags a scan may have (market cap in millions of dollars)
SCAN_ROWS = 50                                    # IB's most rows a scan sends
SCAN_SYMBOL = re.compile(r"^[A-Z][A-Z0-9]{0,5}(\.[A-Z]{1,2})?$")   # a scan's symbols kept ("BRK.B"; not "WSTNU.OLD")
SCANS_AT_ONCE = 2                                 # scans asked of IB at a time (IB allows 10 subscriptions)


def scan_request(code: str, filters: dict[str, float], rows: int) -> tuple[str, dict[str, float], int]:
	"""A scan as IB is asked it: the code checked (ValueError), the filters of SCAN_FILTERS with a finite value, the
	rows within 1 .. SCAN_ROWS."""
	code = code.strip().upper()
	if not SCAN_CODE.match(code):
		raise ValueError(f"not a scan code: {code!r}")
	kept = {}
	for tag, value in filters.items():
		if tag not in SCAN_FILTERS:
			raise ValueError(f"not a scan filter: {tag!r} (one of {', '.join(SCAN_FILTERS)})")
		value = float(value)
		if value == value and abs(value) != float("inf"):
			kept[tag] = int(value) if value == int(value) else value
	return code, kept, max(1, min(int(rows), SCAN_ROWS))


SNAPSHOTS_MAX = 1000                  # symbols a snapshot request may ask on IB (more: refused); Charts' US Liquid has 700 (2026-12-15)
HOLD = 50                             # market data lines kept open for snapshots (IB's default: 100 lines in all; the
                                      # charts' live quotes use others): a scan's 50 symbols
AT_ONCE = 15                          # lines being opened at a time (beyond HOLD: closed once their numbers came)
RATE = 18.0                           # lines opened a second at most (an open and a cancel: 36 of the 45 messages a
                                      # second ibkrio paces to; was 12 until 2026-12-15: five screens of 50 took 21 s)
WAIT = 3.0                            # s a new line is waited for at most
IDLE = 15 * 60.0                      # s: a held line not asked for this long is closed
LINES_FULL = 101                      # IB: "Max number of tickers has been reached"
LINES_FULL_WAIT = 2.0                 # s after it before the symbol is tried again
LINES_FULL_TRIES = 3
LOG_EVERY = 500                       # lines opened: logged every this many
DAYS_AT_ONCE = 6                      # daily bars requests on their way at a time (ibkrio sends HISTORY_AT_ONCE)
DAY_BARS = 5                          # daily bars asked per symbol (a long weekend, a holiday)
NEW_YORK = ZoneInfo("America/New_York")
SESSION_OPEN, SESSION_END = dtime(9, 30), dtime(16, 0)
PREMARKET_START = dtime(4, 0)         # New York: when the pre-market begins (as market.py's)


class DayNumbers(NamedTuple):
	"""What a symbol's daily bars add to IB's snapshot: the previous trading day's volume, and outside the regular
	session its last close and when that was (0.0 / None: not known, or in the session)."""
	prev_volume: float = 0.0
	close: float = 0.0
	close_time: datetime | None = None


def ny_day(ts: datetime) -> date:
	return ts.astimezone(NEW_YORK).date()


def part_of_day(now: datetime) -> tuple[date, str]:
	"""(New York's date, "pre" | "session" | "after"): the daily bars' numbers change only between these."""
	local = now.astimezone(NEW_YORK)
	t = local.time()
	return local.date(), "pre" if t < SESSION_OPEN else "session" if t < SESSION_END else "after"


def _session_end(day: date) -> datetime:
	return datetime.combine(day, SESSION_END, NEW_YORK).astimezone(timezone.utc)


def day_numbers(rows: list, now: datetime) -> DayNumbers:
	"""A symbol's numbers from its daily bars of the regular session (``rows``: BarData, oldest first, each at its
	day's midnight in New York): the volume of the last day before today (IB's close tick is that day's close);
	today's close after 16:00 once today has a bar; before the open, and on a day without a session (a weekend, a
	holiday), the last day's close. (A half day's close is at 13:00: its time is still given as 16:00.)"""
	today, part = part_of_day(now)
	before = [b for b in rows if ny_day(b.ts) < today]
	todays = next((b for b in rows if ny_day(b.ts) == today), None)
	prev = before[-1] if before else None
	volume = float(prev.volume) if prev is not None else 0.0
	if todays is not None:
		if part == "after":
			return DayNumbers(volume, todays.close, _session_end(today))
		return DayNumbers(volume)                    # in the session: no close yet
	if prev is not None:
		return DayNumbers(volume, prev.close, _session_end(ny_day(prev.ts)))
	return DayNumbers()


def premarket_day(now: datetime, last_close: datetime | None) -> date | None:
	"""The day whose pre-market volume a snapshot carries: today from 4:00 New York on a weekday (a holiday: none
	traded, 0), else the day of the last session's close (``DayNumbers.close_time``; None: not known)."""
	local = now.astimezone(NEW_YORK)
	if local.weekday() < 5 and local.time() >= PREMARKET_START:
		return local.date()
	return ny_day(last_close) if last_close is not None else None


def premarket_span(day: date) -> tuple[datetime, datetime]:
	"""4:00 to 9:30 New York of ``day``, in UTC."""
	return (datetime.combine(day, PREMARKET_START, NEW_YORK).astimezone(timezone.utc),
		datetime.combine(day, SESSION_OPEN, NEW_YORK).astimezone(timezone.utc))


def premarket_from_bars(rows: list, day: date) -> float:
	"""The shares of ``day``'s pre-market from its intraday bars of all hours (``rows``: BarData, each at its start):
	the bars starting from 4:00 to before 9:30 New York."""
	start, opens = premarket_span(day)
	return float(sum(b.volume for b in rows if start <= b.ts < opens))


class SmallFirst:
	"""``n`` at a time, the waiting ones of the smallest request first (among equals the one that came first): a
	watchlist's dozen symbols do not wait behind a screen's five hundred (they did: half a minute after a start).
	``async with gate.of(size, key)``; ``hurry(key, size)``: a waiting ``key`` asked again by a smaller request."""

	def __init__(self, n: int) -> None:
		self.free = n
		self._waiting: list[list] = []                # [size, number, future, key]
		self._number = 0

	def of(self, size: int, key: Any = None) -> "_Turn":
		return _Turn(self, size, key)

	def hurry(self, key: Any, size: int) -> None:
		for entry in self._waiting:
			if entry[3] == key and entry[0] > size:
				entry[0] = size

	async def _enter(self, size: int, key: Any) -> None:
		if self.free > 0:
			self.free -= 1
			return
		self._number += 1
		entry = [size, self._number, asyncio.get_running_loop().create_future(), key]
		self._waiting.append(entry)
		try:
			await entry[2]
		except asyncio.CancelledError:
			if entry in self._waiting:
				self._waiting.remove(entry)
			elif not entry[2].cancelled():            # its turn had come: handed on
				self._leave()
			raise

	def _leave(self) -> None:
		while self._waiting:
			entry = min(self._waiting, key=lambda e: (e[0], e[1]))
			self._waiting.remove(entry)
			if not entry[2].done():
				entry[2].set_result(None)
				return
		self.free += 1


class _Turn:
	def __init__(self, gate: SmallFirst, size: int, key: Any) -> None:
		self.gate, self.size, self.key = gate, size, key

	async def __aenter__(self) -> None:
		await self.gate._enter(self.size, self.key)

	async def __aexit__(self, *_exc: Any) -> None:
		self.gate._leave()


class LinePool:
	"""IB's snapshots from market data lines (``open_line``: symbol -> an open ibkrio DayLine): up to ``hold`` kept
	open, the one asked for longest ago closed first (never one of the request at hand); ``at_once`` being opened at a
	time, ``rate`` a second."""

	def __init__(self, open_line: Callable[[str], Awaitable[Any]], *, hold: int = HOLD, at_once: int = AT_ONCE,
			rate: float = RATE, wait: float = WAIT, idle: float = IDLE,
			clock: Callable[[], float] = time.monotonic) -> None:
		self.open_line = open_line
		self.hold, self.rate, self.wait, self.idle, self.clock = hold, rate, wait, idle, clock
		self.at_once = at_once
		self._gate = SmallFirst(at_once)                     # lines being opened: a small request's first
		self._lines: OrderedDict[str, Any] = OrderedDict()   # symbol -> its held line, the one asked for longest ago first
		self._used: dict[str, float] = {}                    # symbol -> when its line was last asked for
		self._opening: dict[str, asyncio.Future] = {}        # symbol -> its snapshot while its line opens
		self._next = 0.0                                     # loop time the next line may be opened
		self.opened = 0                                      # lines opened since the start (each an IB request)
		self.error: Exception | None = None                  # the last open's error (cleared by a good one)

	@property
	def held(self) -> list[str]:
		return list(self._lines)

	def drop_all(self) -> None:
		"""Every held line forgotten (the connection to IB was lost: they are gone; closed without a cancel where
		it is not back yet)."""
		for line in self._lines.values():
			line.close()
		self._lines.clear()

	async def stop(self) -> None:
		self.drop_all()

	def _sweep(self) -> None:
		now = self.clock()
		for symbol in [s for s in self._lines if now - self._used.get(s, now) >= self.idle]:
			self._lines.pop(symbol).close()

	async def get(self, symbols: list[str]) -> dict[str, Any]:
		"""The symbols' snapshots (those IB has: the others left out)."""
		self._sweep()
		wanted = list(dict.fromkeys(symbols))
		mine = set(wanted)
		found = await asyncio.gather(*(self._one(s, mine) for s in wanted))
		return {s: snap for s, snap in zip(wanted, found) if snap is not None}

	async def _one(self, symbol: str, mine: set[str]) -> Any:
		self._used[symbol] = self.clock()
		line = self._lines.get(symbol)
		if line is not None and line.error is None and not line.closed:
			self._lines.move_to_end(symbol)
			if not line.ready:
				await line.wait(self.wait)
			return _snapshot(line)
		self._lines.pop(symbol, None)
		future = self._opening.get(symbol)
		if future is not None:
			self._gate.hurry(symbol, len(mine))      # (waiting for a larger request's turn: this one's instead)
			return await asyncio.shield(future)
		future = self._opening[symbol] = asyncio.get_running_loop().create_future()
		try:
			snap = await self._open(symbol, mine)
		except asyncio.CancelledError:
			future.cancel()
			raise
		finally:
			self._opening.pop(symbol, None)
		if not future.done():
			future.set_result(snap)
		return snap

	async def _pace(self) -> None:
		loop = asyncio.get_running_loop()
		now = loop.time()
		start = max(now, self._next)
		self._next = start + 1.0 / self.rate
		if start > now:
			await asyncio.sleep(start - now)

	def _room(self, mine: set[str]) -> bool:
		"""Room for one more held line: the one asked for longest ago closed when full (not one of ``mine``)."""
		while len(self._lines) >= self.hold:
			old = next((s for s in self._lines if s not in mine), None)
			if old is None:
				return False
			self._lines.pop(old).close()
		return True

	async def _open(self, symbol: str, mine: set[str]) -> Any:
		async with self._gate.of(len(mine), symbol):
			line = None
			for _ in range(LINES_FULL_TRIES):
				await self._pace()
				try:
					line = await self.open_line(symbol)
				except asyncio.CancelledError:
					raise
				except Exception as exc:
					log.info("snapshot %s: %s", symbol, exc)
					self.error = exc
					return None
				self.opened += 1
				if self.opened % LOG_EVERY == 0:
					log.info("snapshots: %d market data lines opened at IB since the start", self.opened)
				await line.wait(self.wait)
				if line.error is not None and line.error.code == LINES_FULL:     # every line in use: later
					log.info("snapshots: no market data line free, %s again in %.0f s", symbol, LINES_FULL_WAIT)
					await asyncio.sleep(LINES_FULL_WAIT)
					continue
				break
			snap = _snapshot(line, self)
			if line.error is None and self._room(mine):
				self._lines[symbol] = line
			else:
				line.close()
			return snap


def _snapshot(line: Any, pool: LinePool | None = None) -> Any:
	try:
		snap = line.snapshot()
	except IBKRError as exc:
		log.info("snapshot %s: %s", line.symbol, exc)
		if pool is not None:
			pool.error = exc
		return None
	if pool is not None:
		pool.error = None
	return snap
