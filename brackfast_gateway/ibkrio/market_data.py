"""Historical and latest market data: alpacio's MarketDataClient methods for stocks.

get_stock_bars (reqHistoricalData, paged backwards in chunks), get_stock_trades /
get_stock_quotes (reqHistoricalTicks, 1000 per page), get_stock_latest_quotes /
get_stock_latest_trades (a market data line, held until the values arrive). get_news: headlines
(reqHistoricalNews) of the account's news providers (reqNewsProviders), per symbol or, without symbols, from the
providers' broad tapes ("BRFG:BRFG_ALL").
Results are ``{symbol: [...]}`` as with alpacio; bars oldest first.
"""
from __future__ import annotations

import asyncio
import logging
import re
from datetime import date, datetime, timedelta, timezone
from typing import Iterable

from . import contracts as _contracts
from .connection import IBClient
from .contracts import Contracts
from .errors import IBKRError
from .models.ib import (
	Contract, HeadTimestamp, HistoricalData, HistoricalNews, HistoricalNewsEnd, HistoricalTickBidAsk, HistoricalTickLast,
	HistoricalTicks, NewsProvider, NewsProviders, TickPrice, TickSize, TickString,
)
from .models.market import (
	BarData, BarsParams, NewsArticle, QuoteData, QuotesParams, Snapshot, TradeData, TradesParams,
)
from .protocol import Out, duration, et_midnight, format_datetime, parse_datetime

_TF = re.compile(r"^(\d+)\s*(S|Sec|T|Min|H|Hour|D|Day|W|Week|M|Month)$", re.IGNORECASE)
_UNITS = {
	"s": "sec", "sec": "sec", "t": "min", "min": "min", "h": "hour", "hour": "hour",
	"d": "day", "day": "day", "w": "week", "week": "week", "m": "month", "month": "month",
}
_SECONDS = {"sec": 1, "min": 60, "hour": 3600, "day": 86400, "week": 7 * 86400, "month": 31 * 86400}
# calendar days of history per request (IB limits bars per request; small bars need small chunks)
_CHUNK_DAYS = {"sec": 0.02, "min": 5, "hour": 60, "day": 3650, "week": 3650 * 3, "month": 3650 * 3}

# tick types of a market data line: live and delayed
BID_SIZE, BID, ASK, ASK_SIZE, LAST, LAST_SIZE, LAST_TIMESTAMP = 0, 1, 2, 3, 4, 5, 45
HIGH, LOW, VOLUME, CLOSE, OPEN = 6, 7, 8, 9, 14       # the day's (CLOSE: the previous day's close)
DELAYED = {66: BID, 67: ASK, 68: LAST, 69: BID_SIZE, 70: ASK_SIZE, 71: LAST_SIZE, 88: LAST_TIMESTAMP,
	72: HIGH, 73: LOW, 74: VOLUME, 75: CLOSE, 76: OPEN}
SNAPSHOT_WAIT = 3.0                  # s a snapshot's line is held at most
SNAPSHOT_GRACE = 0.4                 # s it is held for the rest once the last, the close and the volume came


def minute_end(end: datetime | None, span: timedelta, size: str) -> tuple[datetime | None, timedelta]:
	"""An intraday request's end moved on to the next whole minute (the span longer by as much, so it still reaches
	back as far), when that is not in the future. Measured 2026-12-15: IB answers requests of minute or hour bars that
	end within a minute (9:29:59, 9:59:59) about one every 6 seconds, those ending on a whole minute at once (30
	symbols' pre-market 30m bars: 48 s against 4 s). The bars after the asked end are dropped by the caller (``_bars``
	keeps start <= ts <= end); seconds bars and daily and longer ones keep their end."""
	if end is None or not ("min" in size or "hour" in size) or (end.second == 0 and end.microsecond == 0):
		return end, span
	up = end.replace(second=0, microsecond=0) + timedelta(minutes=1)
	if up > datetime.now(timezone.utc):
		return end, span
	return up, span + (up - end)


def bar_size(timeframe: str) -> tuple[str, str, int]:
	"""Alpaca timeframe ("5Min", "1Hour", "1Day") -> (IB bar size, unit, amount)."""
	m = _TF.match(timeframe.strip())
	if m is None:
		raise ValueError(f"unknown timeframe {timeframe!r}")
	n, g = int(m.group(1)), m.group(2)
	unit = "month" if g == "M" else _UNITS[g.lower()]  # "1M" = month, "1T" = minute, as Alpaca
	names = {"sec": "secs", "min": "mins" if n > 1 else "min", "hour": "hours" if n > 1 else "hour",
		"day": "day", "week": "week", "month": "month"}
	return f"{n} {names[unit]}", unit, n


def bar_from_ib(bar, unit: str) -> BarData:
	if unit in ("day", "week", "month"):
		day = parse_datetime(bar.date)
		ts = et_midnight(day if isinstance(day, date) and not isinstance(day, datetime) else day.date())
	else:
		ts = parse_datetime(bar.date)
	return BarData(timestamp=ts, open=bar.open, high=bar.high, low=bar.low, close=bar.close,
		volume=float(bar.volume), trade_count=bar.count if bar.count >= 0 else None,
		vwap=bar.wap if bar.wap > 0 else None)


# IB has no bars before 1980 and answers a request ending before it with error 162 "Invalid end time" (2026-12-02:
# an end of 1980-01-10 gave no bars, 1979-06-01 the error)
FIRST_HISTORY = datetime(1980, 1, 1, tzinfo=timezone.utc)

NEWS_PAGE = 300                  # reqHistoricalNews' totalResults at most
_META = re.compile(r"^\{[^}]*\}")      # a headline's metadata in front: "{A:800015:L:en}"


def news_time(text: str) -> datetime:
	"""reqHistoricalNews' time ("2026-11-27 18:09:00.0", UTC: a story stamped 18:17 was the close of a half day,
	13:00 New York) -> datetime."""
	return datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


def news_text(value: datetime) -> str:
	return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.0")


def headline_of(text: str) -> str:
	"""A headline without the metadata IB puts in front of some."""
	return _META.sub("", text, count=1).strip()


def _symbols(symbols: Iterable[str] | str) -> list[str]:
	return [symbols] if isinstance(symbols, str) else list(symbols)


class MarketDataClient:
	log_name = "data"              # logger ibkrio.data (as the IBKR attribute)

	def __init__(self, client: IBClient, contracts: Contracts, *, max_concurrent: int = 1):
		self._client = client
		self._contracts = contracts
		self._log = logging.getLogger(f"ibkrio.{self.log_name}")
		# one history request at a time by default: TWS fetches them one after the other and leaves the rest unanswered
		# meanwhile, so with several open the later ones ran into the timeout. IB Gateway answers them in parallel
		# (2026-12-02, 8 first pages of 5m bars: 5.7 s one at a time, 2.7 s with 4, 1.6 s with 8): max_concurrent
		self.max_concurrent = max_concurrent
		self._sem = asyncio.Semaphore(max_concurrent)
		self._providers: list[NewsProvider] | None = None     # reqNewsProviders' answer, asked once
		self._tapes: dict[str, int | None] = {}                # provider code -> its broad tape's conId (None: none)
		self._heads: dict[tuple, datetime | None] = {}         # (conId, what, rth) -> IB's first bar (reqHeadTimeStamp;
		                                                       # None: IB said it has none to tell)

	# -- news ------------------------------------------------------------------

	async def get_news_providers(self, timeout: float = 10.0) -> list[NewsProvider]:
		"""The news providers this account may ask (asked once per client)."""
		if self._providers is None:
			found = await self._client.collect_global((Out.REQ_NEWS_PROVIDERS,), (), NewsProviders, timeout=timeout)
			self._providers = found[0].providers if found else []
		return self._providers

	async def historical_news(self, con_id: int, providers: list[str], start: datetime | None = None,
			end: datetime | None = None, limit: int = 50) -> list[HistoricalNews]:
		"""A contract's headlines from ``start`` (None: whatever their age) up to ``end`` (None: now), newest first,
		``limit`` at most. Paged backwards: NEWS_PAGE a request without a start, the next one ending at the oldest so
		far, until ``start`` is passed or IB has no more (with a start IB answers its oldest headlines from then on,
		not the newest: checked 2026-11-28). A story sent again under another id (Dow Jones does) is left out."""
		out: dict[str, HistoricalNews] = {}
		seen: set[tuple[str, str]] = set()             # (time, headline): the same story under another article id
		client = self._client
		while len(out) < limit:
			wanted = min(NEWS_PAGE, limit - len(out))

			def send(req_id: int, end=end, wanted=wanted) -> None:
				client.send(Out.REQ_HISTORICAL_NEWS, req_id, con_id, "+".join(providers), "",
					news_text(end) if end else "", wanted, "")

			answer = await client.collect(send, HistoricalNews, HistoricalNewsEnd)
			page = [m for m in answer if isinstance(m, HistoricalNews)]
			fresh = [m for m in page if m.article_id not in out]
			for m in fresh:
				key = (m.time, headline_of(m.headline))
				if key not in seen:
					seen.add(key)
					out[m.article_id] = m
			more = any(isinstance(m, HistoricalNewsEnd) and m.has_more for m in answer)
			if not fresh or not more:
				break
			end = min(news_time(m.time) for m in page)
			if start is not None and end < start:
				break
		kept = [m for m in out.values() if start is None or news_time(m.time) >= start]
		return sorted(kept, key=lambda m: m.time, reverse=True)[:limit]

	async def get_news(self, symbols: Iterable[str] | str = (), *, limit: int = 50,
			start: datetime | None = None) -> list[NewsArticle]:
		"""The newest headlines about ``symbols`` (none: the providers' broad tapes, the whole market's), newest
		first, ``limit`` at most, from ``start`` on. IBKRError when the account has no news provider."""
		codes = [p.code for p in await self.get_news_providers()]
		if not codes:
			raise IBKRError(0, "IB: this account has no news providers")
		wanted = _symbols(symbols)
		if wanted:
			details = await self._contracts.resolve_many(wanted)
			asks = [(details[s].contract.con_id, codes, [s]) for s in wanted]
		else:
			asks = [(con, [code], []) for code in codes if (con := await self._tape(code)) is not None]
		found = await asyncio.gather(*(self.historical_news(con, use, start, None, limit) for con, use, _ in asks))
		out: dict[str, NewsArticle] = {}
		for (_, _, syms), items in zip(asks, found):
			for m in items:
				known = out.get(m.article_id)
				if known is not None:
					known.symbols.extend(s for s in syms if s not in known.symbols)
					continue
				out[m.article_id] = NewsArticle(id=m.article_id, headline=headline_of(m.headline),
					created_at=news_time(m.time), symbols=list(syms), source=m.provider_code)
		return sorted(out.values(), key=lambda n: n.created_at, reverse=True)[:limit]

	async def _tape(self, code: str) -> int | None:
		"""A provider's broad tape contract ("BRFG:BRFG_ALL", secType NEWS): its conId, None where IB has none
		(Dow Jones Global Equity Trader, DJ-N); asked once."""
		if code not in self._tapes:
			try:
				found = await self._contracts.details(Contract(symbol=f"{code}:{code}_ALL", sec_type="NEWS", exchange=code))
			except IBKRError:
				found = []
			self._tapes[code] = found[0].contract.con_id if found else None
		return self._tapes[code]

	# -- bars ------------------------------------------------------------------

	async def get_stock_bars(self, params: BarsParams, *, max_pages: int | None = None) -> dict[str, list[BarData]]:
		"""Bars per symbol from ``start`` to ``end`` (default now), oldest first."""
		results = await asyncio.gather(*(self._bars(s, params, max_pages) for s in params.symbols))
		return {s: bars for s, bars in zip(params.symbols, results)}

	async def _bars(self, symbol: str, params: BarsParams, max_pages: int | None) -> list[BarData]:
		size, unit, n = bar_size(params.timeframe)
		contract = await self._contracts.contract(symbol)
		adjusted = params.adjustment in ("dividend", "all")
		# crypto (Paxos): IB wants AGGTRADES for its history (error 10299 with TRADES)
		what = "ADJUSTED_LAST" if adjusted else "AGGTRADES" if contract.sec_type == "CRYPTO" else "TRADES"
		now = datetime.now(timezone.utc)
		end = min(params.end or now, now)
		start = max(params.start or end - timedelta(seconds=_SECONDS[unit] * n * 1000), FIRST_HISTORY)
		if end <= start:                                 # all of it before IB's first bars
			return []
		head = await self.first_bar_time(contract, what, params.rth)
		if head is not None:
			# before a symbol's first bar (a new listing, a spin-off) IB answers some requests not at all, not even
			# "no data": each cost the 60 s timeout (2026-12-16: SNDK's daily bars from July 2024, listed February 2025;
			# the bar cache asks for the time before the first bar it has)
			if end < head - timedelta(days=1):
				return []
			start = max(start, head - timedelta(days=1))  # (a daily bar's time is its day's start, before the head's)
		chunk = timedelta(days=_CHUNK_DAYS[unit] * max(1, n if unit in ("sec", "min") else 1))
		if adjusted:
			# ADJUSTED_LAST only up to now: one request over the whole span
			if params.end is not None and params.end < now - timedelta(days=1):
				raise ValueError("adjustment dividend / all (IB ADJUSTED_LAST) cannot end in the past")
			chunk = end - start + timedelta(days=1)
		bars: dict[datetime, BarData] = {}
		pages = empty = 0
		cursor = end
		while cursor > start:
			span = min(chunk, cursor - start)
			if unit in ("day", "week", "month"):
				span = max(span, timedelta(days=1))
			page = await self._history(contract, None if adjusted else cursor, span, size, what, params.rth)
			pages += 1
			got = [bar_from_ib(b, unit) for b in page.bars]
			for b in got:
				bars.setdefault(b.timestamp, b)
			if adjusted or (max_pages is not None and pages >= max_pages):
				break
			# the newest ``limit`` bars are all there (pages come newest first): no older page is needed
			if params.limit is not None and sum(1 for ts in bars if start <= ts <= end) >= params.limit:
				break
			# weekends / holidays give empty pages; several in a row: no older data (before the IPO)
			empty = 0 if got else empty + 1
			if empty >= 3:
				break
			before = cursor
			cursor -= span
			first = min((b.timestamp for b in got), default=None)
			# IB counts trading days: it may reach further back. And a request for daily bars may end early: IB gives
			# none across 1996-12-10 in one request (2026-12-02: 7 years up to 2001 came back as 4, 60 years as 30,
			# the bars before it only with a request ending there), so the next page goes on from the oldest bar that
			# came, not from where the span began (that left a hole of 2.5 years)
			# (a second before it, as a chart's older page asks: that is the request seen to bring them)
			if first is not None and first < cursor:
				cursor = first
			elif first is not None and unit in ("day", "week", "month") and first < before:
				cursor = first - timedelta(seconds=1)
		out = [b for b in bars.values() if start <= b.timestamp <= end]
		out.sort(key=lambda b: b.timestamp, reverse=params.sort == "desc")
		if params.limit is not None:
			out = out[-params.limit:] if params.sort != "desc" else out[:params.limit]
		return out

	async def first_bar_time(self, contract, what: str, rth: bool) -> datetime | None:
		"""IB's first bar of a contract (reqHeadTimeStamp), asked once per contract, kind and hours; None: not known
		(no answer, an error, a contract without a conId)."""
		con_id = getattr(contract, "con_id", None)
		if not con_id:
			return None
		key = (con_id, what, bool(rth))
		if key in self._heads:
			return self._heads[key]

		def send(req_id: int) -> None:
			self._client.send(Out.REQ_HEAD_TIMESTAMP, req_id, *contract.wire(), False, bool(rth), what, 2)

		try:
			async with self._sem:
				items = await self._client.collect(send, HeadTimestamp, single=True, timeout=10)
			head = datetime.fromtimestamp(int(items[0].timestamp), timezone.utc)
		except IBKRError as exc:                         # IB's answer: not asked again (the bars are asked as before)
			self._log.info("first bar of %s (%s): not known: %s", getattr(contract, "symbol", con_id), what, exc)
			self._heads[key] = None
			return None
		except Exception as exc:                         # no answer: asked again next time
			self._log.info("first bar of %s (%s): not known: %s", getattr(contract, "symbol", con_id), what, exc)
			return None
		self._heads[key] = head
		return head

	async def _history(self, contract, end: datetime | None, span: timedelta, size: str, what: str,
			rth: bool) -> HistoricalData:
		client = self._client
		end, span = minute_end(end, span, size)

		def send(req_id: int) -> None:
			client.send(Out.REQ_HISTORICAL_DATA, req_id, *contract.wire(), False, format_datetime(end),
				size, duration(span), rth, what, 2, False, "")

		async with self._sem:
			try:
				items = await client.collect(send, HistoricalData, single=True, timeout=max(client.timeout, 60))
			except IBKRError as exc:
				if exc.code == 162 and "returned no data" in exc.message.lower():
					return HistoricalData(0, "", "", [])
				raise
		return items[0]

	# -- historical ticks ------------------------------------------------------------

	async def get_stock_trades(self, params: TradesParams, *, max_pages: int | None = None) -> dict[str, list[TradeData]]:
		"""Trades from ``start`` on (pages of 1000; ``limit`` caps the total per symbol, default 10000)."""
		out = {}
		for symbol in params.symbols:
			ticks = await self._ticks(symbol, params, "TRADES", max_pages)
			out[symbol] = [TradeData(timestamp=datetime.fromtimestamp(t.time, timezone.utc), price=t.price,
				size=float(t.size), exchange=t.exchange or None,
				conditions=[c for c in t.special_conditions.split() if c]) for t in ticks]
		return out

	async def get_stock_quotes(self, params: QuotesParams, *, max_pages: int | None = None) -> dict[str, list[QuoteData]]:
		"""Quotes (top of book changes) from ``start`` on, as get_stock_trades."""
		out = {}
		for symbol in params.symbols:
			ticks = await self._ticks(symbol, params, "BID_ASK", max_pages)
			out[symbol] = [QuoteData(timestamp=datetime.fromtimestamp(t.time, timezone.utc), bid_price=t.bid_price,
				bid_size=float(t.bid_size), ask_price=t.ask_price, ask_size=float(t.ask_size)) for t in ticks]
		return out

	async def _ticks(self, symbol: str, params, what: str, max_pages: int | None) -> list:
		client = self._client
		contract = await self._contracts.contract(symbol)
		limit = params.limit or 10000
		start = params.start or datetime.now(timezone.utc) - timedelta(hours=1)
		end = params.end
		ticks: list = []
		pages = 0
		cursor = start
		while len(ticks) < limit:
			def send(req_id: int, cursor=cursor) -> None:
				client.send(Out.REQ_HISTORICAL_TICKS, req_id, *contract.wire(), False, format_datetime(cursor),
					format_datetime(end) if end else "", 1000, what, params.rth, True, "")

			async with self._sem:
				page: HistoricalTicks = (await client.collect(send, HistoricalTicks, single=True,
					timeout=max(client.timeout, 60)))[0]
			pages += 1
			new = [t for t in page.ticks if not ticks or t.time >= ticks[-1].time]
			if ticks and new:
				# the next page starts at the last second again: drop what we have of it
				last = ticks[-1].time
				same = sum(1 for t in ticks if t.time == last)
				new = new[same:] if all(t.time == last for t in new[:same]) else new
			if not new:
				break
			ticks.extend(new)
			if len(page.ticks) < 1000 or (max_pages is not None and pages >= max_pages):
				break
			if end is not None and ticks[-1].time >= end.timestamp():
				break
			cursor = datetime.fromtimestamp(ticks[-1].time, timezone.utc)
		return ticks[:limit]

	# -- latest ----------------------------------------------------------------------

	async def get_stock_latest_quotes(self, symbols: Iterable[str] | str, *, feed: str | None = None,
			wait: float = 4.0) -> dict[str, QuoteData]:
		"""Current bid / ask (symbols without a quote within ``wait`` seconds are left out)."""
		snaps = await asyncio.gather(*(self._snapshot(s, wait, want_quote=True) for s in _symbols(symbols)))
		return {s: q for s, (q, _) in zip(_symbols(symbols), snaps) if q is not None}

	async def get_stock_latest_trades(self, symbols: Iterable[str] | str, *, feed: str | None = None,
			wait: float = 4.0) -> dict[str, TradeData]:
		"""Last trade price and size (IB's last tick; its time from the last timestamp tick)."""
		snaps = await asyncio.gather(*(self._snapshot(s, wait, want_quote=False) for s in _symbols(symbols)))
		return {s: t for s, (_, t) in zip(_symbols(symbols), snaps) if t is not None}

	async def open_day_line(self, symbol: str, *, grace: float = SNAPSHOT_GRACE, resolve: bool = False) -> DayLine:
		"""A market data line for one symbol's numbers of the day, open until ``DayLine.close`` (its values stream
		on: asking them again costs no request). The contract is not resolved first (a request saved; ``resolve``:
		it is, e.g. after an ambiguous symbol's 200)."""
		contract = await self._contracts.contract(symbol) if resolve else _contracts.to_contract(symbol)
		await self._client.connect()
		line = DayLine(self._client, symbol, grace)
		line.open(contract)
		return line

	async def get_stock_snapshot(self, symbol: str, *, wait: float = SNAPSHOT_WAIT, grace: float = SNAPSHOT_GRACE,
			resolve: bool = False) -> Snapshot | None:
		"""One symbol's numbers of the day from a market data line held until they came, then closed
		(``DayLine.snapshot``). None: IB knows no such stock (200) or sent nothing. IBKRError: IB refused (101:
		too many market data lines open, try again later)."""
		line = await self.open_day_line(symbol, grace=grace, resolve=resolve)
		try:
			await line.wait(wait)
		finally:
			line.close()
		return line.snapshot()

	async def _snapshot(self, symbol: str, wait: float, want_quote: bool) -> tuple[QuoteData | None, TradeData | None]:
		client = self._client
		contract = await self._contracts.contract(symbol)
		values: dict[int, float] = {}
		last_time: list[datetime] = []
		done = asyncio.get_running_loop().create_future()
		errors: list = []
		dropped: list[bool] = []

		def on_msg(msg) -> None:
			cls = type(msg)
			if cls is TickPrice:
				t = DELAYED.get(msg.tick_type, msg.tick_type)
				if msg.price > 0:
					values[t] = msg.price
				if msg.size is not None and t in (BID, ASK, LAST):
					values[{BID: BID_SIZE, ASK: ASK_SIZE, LAST: LAST_SIZE}[t]] = float(msg.size)
			elif cls is TickSize:
				t = DELAYED.get(msg.tick_type, msg.tick_type)
				if msg.size is not None:
					values[t] = float(msg.size)
			elif cls is TickString and DELAYED.get(msg.tick_type, msg.tick_type) == LAST_TIMESTAMP and msg.value:
				last_time[:] = [datetime.fromtimestamp(int(msg.value), timezone.utc)]
			quote_ok = all(k in values for k in (BID, ASK, BID_SIZE, ASK_SIZE))
			trade_ok = LAST in values and LAST_SIZE in values and last_time
			if (quote_ok if want_quote else trade_ok) and not done.done():
				done.set_result(None)

		def on_error(err) -> None:
			if err.code in (10167, 10089, 354, 10168, 200, 10197) and not done.done():
				errors.append(err)
				if err.code != 10167:  # 10167: delayed data shown instead; keep waiting
					dropped.append(True)  # the gateway ended the request: no cancel
					done.set_result(None)

		await client.connect()
		req_id = client.next_req_id()
		client.subscribe(req_id, on_msg, on_error)
		client.send(Out.REQ_MKT_DATA, 11, req_id, *contract.wire(), False, "", False, False, "")
		try:
			await asyncio.wait_for(done, wait)
		except asyncio.TimeoutError:
			pass
		finally:
			client.unsubscribe(req_id)
			if client.is_ready and not dropped:
				client.send(Out.CANCEL_MKT_DATA, 2, req_id)
		if errors and not values:
			self._log.warning("%s: %s (%d)", symbol, errors[0].message, errors[0].code)
		now = datetime.now(timezone.utc)
		quote = None
		if BID in values and ASK in values:
			quote = QuoteData(timestamp=now, bid_price=values[BID], bid_size=values.get(BID_SIZE, 0.0),
				ask_price=values[ASK], ask_size=values.get(ASK_SIZE, 0.0))
		trade = None
		if LAST in values:
			trade = TradeData(timestamp=last_time[0] if last_time else now, price=values[LAST],
				size=values.get(LAST_SIZE, 0.0))
		return quote, trade


class DayLine:
	"""An open market data line (reqMktData) collecting one symbol's numbers of the day as IB streams them:
	``snapshot`` gives alpacio's snapshot from what has come: ``latest_trade`` IB's last (pre-market and after-hours
	trades included), ``latest_quote`` bid / ask, ``daily_bar`` the day's open / high / low / volume with the last as
	close (its timestamp: now), ``prev_daily_bar`` the previous close (IB's close tick; its volume not known: 0);
	``delayed``: IB sent delayed ticks (no subscription). ``ready`` once the last, the previous close and the volume
	came and the day's open / high / low and the quote too, or ``grace`` s after the first three (a symbol without a
	trade today has no last; before the open IB sends no open / high / low)."""

	def __init__(self, client: IBClient, symbol: str, grace: float = SNAPSHOT_GRACE) -> None:
		self._client = client
		self.symbol = symbol
		self.grace = grace
		self.values: dict[int, float] = {}
		self.last_time: datetime | None = None
		self.delayed = False
		self.error = None                      # IB's error that ended the line (an ErrorMsg)
		self.req_id = 0
		self.closed = False
		self._ready = asyncio.Event()
		self._grace: asyncio.TimerHandle | None = None

	@property
	def ready(self) -> bool:
		return self._ready.is_set()

	def open(self, contract: Contract) -> None:
		client = self._client
		self.req_id = client.next_req_id()
		client.subscribe(self.req_id, self._on_msg, self._on_error)
		client.send(Out.REQ_MKT_DATA, 11, self.req_id, *contract.wire(), False, "", False, False, "")

	async def wait(self, timeout: float) -> bool:
		"""Until ``ready`` (or IB ended the line), at most ``timeout`` s."""
		try:
			await asyncio.wait_for(self._ready.wait(), timeout)
		except asyncio.TimeoutError:
			pass
		return self.ready

	def close(self) -> None:
		"""The line cancelled (not when IB ended it, or the connection is gone)."""
		if self.closed:
			return
		self.closed = True
		if self._grace is not None:
			self._grace.cancel()
		self._client.unsubscribe(self.req_id)
		if self._client.is_ready and self.error is None:
			self._client.send(Out.CANCEL_MKT_DATA, 2, self.req_id)

	def _done(self) -> None:
		self._ready.set()

	def _on_msg(self, msg) -> None:
		cls = type(msg)
		values = self.values
		if cls is TickPrice or cls is TickSize:
			t = DELAYED.get(msg.tick_type, msg.tick_type)
			if t != msg.tick_type:
				self.delayed = True
			if cls is TickPrice:
				if msg.price > 0:
					values[t] = msg.price
			elif msg.size is not None:
				values[t] = float(msg.size)
		elif cls is TickString and DELAYED.get(msg.tick_type, msg.tick_type) == LAST_TIMESTAMP and msg.value:
			self.last_time = datetime.fromtimestamp(int(msg.value), timezone.utc)
		if not self.ready and CLOSE in values and VOLUME in values:
			if LAST in values and all(k in values for k in (OPEN, HIGH, LOW, BID, ASK)):
				self._done()
			elif self._grace is None:
				self._grace = asyncio.get_running_loop().call_later(self.grace, self._done)

	def _on_error(self, err) -> None:
		if err.code in (10167, 10089, 10090, 10091, 10168, 10197):   # delayed instead / not subscribed: wait on
			return
		self.error = err                       # IB ended the line: no cancel
		self._client.unsubscribe(self.req_id)
		self._done()

	def snapshot(self) -> Snapshot | None:
		"""The numbers so far. None: IB knows no such stock (200) or sent no price. IBKRError: IB ended the line with
		another error before any number came."""
		values = self.values
		if self.error is not None and not values:
			if self.error.code == 200:
				return None
			raise IBKRError(self.error.code, self.error.message, self.req_id)
		last = values.get(LAST) or values.get(CLOSE)
		if not last:
			return None
		now = datetime.now(timezone.utc)
		trade = TradeData(timestamp=self.last_time or now, price=values[LAST],
			size=values.get(LAST_SIZE, 0.0)) if LAST in values else None
		quote = QuoteData(timestamp=now, bid_price=values[BID], bid_size=values.get(BID_SIZE, 0.0),
			ask_price=values[ASK], ask_size=values.get(ASK_SIZE, 0.0)) if BID in values and ASK in values else None
		day = BarData(timestamp=now, open=values.get(OPEN, 0.0), high=values.get(HIGH, 0.0), low=values.get(LOW, 0.0),
			close=last, volume=values.get(VOLUME, 0.0)) if VOLUME in values or OPEN in values else None
		prev = BarData(timestamp=now, open=0.0, high=0.0, low=0.0, close=values[CLOSE],
			volume=0.0) if CLOSE in values else None
		return Snapshot(latest_trade=trade, latest_quote=quote, daily_bar=day, prev_daily_bar=prev, delayed=self.delayed)
