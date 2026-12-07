"""A screener's data on Interactive Brokers (``IBMarket``'s features "assets", "sectors", "snapshots" and
"market_snapshot"; 2026-12-07). IB has no list of assets and no snapshot of many symbols at once, so:

- **The assets**: Nasdaq Trader's symbol directory (``kinds.listing``: every listed US security, its name, exchange
  and kind, renewed each night), with each company's sector from SEC EDGAR (``sectors.py``), as with Alpaca. No IB
  request. Symbols IB and the protocol cannot write (Nasdaq's "ABR$D" for a preferred share) are left out.
- **A snapshot**: a market data line per symbol, held until its numbers came (``ibkrio``'s ``get_stock_snapshot``,
  about 0.5 - 1 s) and cancelled. ``SnapshotPump`` runs them: AT_ONCE lines at a time, RATE started a second at most
  (each costs two of the 50 messages a second IB allows, and the gateway's orders must not wait behind them), small
  requests (a watchlist, a screen's live refresh) before big ones (the whole market), a symbol asked by two
  requests fetched once. A big request takes a symbol's numbers up to MARKET_KEEP old, so several screens run on
  the whole market one after the other ask IB once. Measured on IB Gateway paper (2026-12-07): about 20 symbols a
  second, so 50 symbols take some 3 s, the directory's 5,300 stocks some 5 minutes, all 13,000 symbols some 11.
- **The previous day's volume and the regular close** (``SnapshotData.prev_volume``, ``close``): IB's market data
  has neither, so they come from each symbol's daily bars of the regular session through the bar cache
  (``day_numbers``), asked once per symbol and part of the day (pre-market, session, after hours). IB answers about 7
  such requests a second, so the first whole-market run of a day takes longer (the 5,300 stocks: some 12 minutes,
  alongside the snapshots); the bars before today are kept in the cache.

IB's own numbers (seen on IB Gateway paper before the open, 2026-12-07): the last trade (pre-market trades too), the
previous session's close (the close tick), today's volume in shares (pre-market too); no open, high or low before
the open (0.0: not known). No pre-market volume (0.0).
"""
from __future__ import annotations

import asyncio
import itertools
import logging
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import Any, Awaitable, Callable, NamedTuple
from zoneinfo import ZoneInfo

from ..ibkrio.errors import IBKRError

log = logging.getLogger("brackfast_gateway.ib")

AT_ONCE = 40                          # market data lines held for snapshots at a time (IB's default: 100 lines; the
                                      # charts' live quotes and bars use the others)
RATE = 18.0                           # snapshots started a second at most (two messages each; ibkrio paces to 45)
BIG = 500                             # a request of more symbols (the whole market) takes kept numbers
MARKET_KEEP = 300.0                   # s: ... this old at most
LINES_FULL_WAIT = 2.0                 # s after IB's 101 (no market data line free) before the symbol is tried again
LINES_FULL = 101                      # IB: "Max number of tickers has been reached"
DAYS_AT_ONCE = 12                     # daily bars requests on their way at a time (ibkrio sends HISTORY_AT_ONCE)
DAY_BARS = 5                          # daily bars asked per symbol (a long weekend, a holiday)
NEW_YORK = ZoneInfo("America/New_York")
SESSION_OPEN, SESSION_END = dtime(9, 30), dtime(16, 0)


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


class SnapshotPump:
	"""IB's snapshots, one market data line per symbol (``fetch``: symbol -> ibkrio Snapshot | None), AT_ONCE at a
	time and RATE a second; small requests first; a big request takes kept numbers up to ``keep`` s old."""

	def __init__(self, fetch: Callable[[str], Awaitable[Any]], *, at_once: int = AT_ONCE, rate: float = RATE,
			keep: float = MARKET_KEEP, clock: Callable[[], float] = time.monotonic) -> None:
		self.fetch = fetch
		self.at_once, self.rate, self.keep, self.clock = at_once, rate, keep, clock
		self._queue: asyncio.PriorityQueue | None = None
		self._seq = itertools.count()
		self._wanted: dict[str, asyncio.Future] = {}      # symbol -> its numbers (on their way)
		self._fetching: set[str] = set()
		self._kept: dict[str, tuple[float, Any]] = {}    # symbol -> (when, its snapshot | None)
		self._workers: list[asyncio.Task] = []
		self._next = 0.0                                  # loop time the next line may be opened
		self.error: Exception | None = None               # the last fetch's error (cleared by a good one)

	def _start(self) -> None:
		if self._queue is None:
			self._queue = asyncio.PriorityQueue()
		if not self._workers:
			loop = asyncio.get_running_loop()
			self._workers = [loop.create_task(self._work()) for _ in range(self.at_once)]

	async def stop(self) -> None:
		for task in self._workers:
			task.cancel()
		if self._workers:
			await asyncio.gather(*self._workers, return_exceptions=True)
		self._workers = []
		for future in self._wanted.values():
			if not future.done():
				future.cancel()
		self._wanted.clear()

	async def get(self, symbols: list[str], big: bool = False) -> dict[str, Any]:
		"""The symbols' snapshots (those IB has: the others left out)."""
		self._start()
		loop = asyncio.get_running_loop()
		now = self.clock()
		out: dict[str, Any] = {}
		waits: dict[str, asyncio.Future] = {}
		for symbol in dict.fromkeys(symbols):
			kept = self._kept.get(symbol)
			if big and kept is not None and now - kept[0] < self.keep:
				if kept[1] is not None:
					out[symbol] = kept[1]
				continue
			future = self._wanted.get(symbol)
			if future is None:
				future = self._wanted[symbol] = loop.create_future()
				self._queue.put_nowait((1 if big else 0, next(self._seq), symbol))
			elif not big:
				self._queue.put_nowait((0, next(self._seq), symbol))   # (queued by a big one: now first)
			waits[symbol] = future
		if waits:
			done = await asyncio.gather(*(asyncio.shield(f) for f in waits.values()))
			out.update((s, snap) for s, snap in zip(waits, done) if snap is not None)
		return out

	async def _pace(self) -> None:
		loop = asyncio.get_running_loop()
		now = loop.time()
		start = max(now, self._next)
		self._next = start + 1.0 / self.rate
		if start > now:
			await asyncio.sleep(start - now)

	async def _work(self) -> None:
		while True:
			_prio, seq, symbol = await self._queue.get()
			future = self._wanted.get(symbol)
			if future is None or future.done() or symbol in self._fetching:
				continue
			self._fetching.add(symbol)
			try:
				await self._pace()
				try:
					snap = await self.fetch(symbol)
					self.error = None
				except IBKRError as exc:
					if exc.code == LINES_FULL:           # every line in use (the charts' too): later
						log.info("snapshots: no market data line free, %s again in %.0f s", symbol, LINES_FULL_WAIT)
						await asyncio.sleep(LINES_FULL_WAIT)
						self._queue.put_nowait((_prio, seq, symbol))
						continue
					log.info("snapshot %s: %s", symbol, exc)
					self.error, snap = exc, None
				except asyncio.CancelledError:
					raise
				except Exception as exc:
					log.info("snapshot %s: %s", symbol, exc)
					self.error, snap = exc, None
				if self.error is None:                   # (a failed one is asked again by the next request)
					self._kept[symbol] = (self.clock(), snap)
				self._wanted.pop(symbol, None)
				if not future.done():
					future.set_result(snap)
			finally:
				self._fetching.discard(symbol)
