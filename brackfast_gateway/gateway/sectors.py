"""A symbol's sector and industry (AssetData.sector / industry), from SEC EDGAR.

Alpaca's assets have neither. The SEC gives each company that files with it a Standard Industrial Classification
(SIC) code and its title ("3674", "Semiconductors & Related Devices"): the industry is that title, the sector one of
ours (SECTORS: about a dozen groups of SIC codes, our own grouping, not GICS or ICB, which are licensed). Public
domain data (works of the US government); the SEC's fair access rules: at most 10 requests a second and a User-Agent
naming the program and a contact (AGENT, RATE).

Two sources: ``company_tickers_exchange.json`` (every listed company's ticker -> its CIK, the SEC's number; asked
again after TICKERS_KEEP) and per company ``data.sec.gov/submissions/CIK##########.json`` (its ``sic`` and
``sicDescription``; about 26 KB). Only the companies of the symbols asked for (the assets that trade) are fetched,
one request at a time at RATE, in the background (the gateway asks its assets itself after the start: market.py's
``_warm_loop``): the first time some 6,000 companies, about 12 minutes, the log saying how far; kept in
a file (``sec-sectors.json`` beside the settings) and asked again after COMPANY_KEEP. Until a company has come its
symbols' sector is "" (not known), as is every symbol the SEC does not list (ETFs, most foreign companies, OTC).
Refused (403 / 429: the SEC blocks a client for a while): stopped, tried again after BACKOFF.

Earnings reports (asked for 2026-12-04, for Brackfast Charts' screens: "days since the last report"): the same
answer lists the company's filings; a form 8-K with item 2.02 ("Results of Operations and Financial Condition") is
how a company furnishes its quarter's results, mostly at the moment it publishes them. Kept per company
(``reports``: when the SEC accepted it, New York "2026-11-02 16:30", and its accession number) back to EARN_YEARS:
the answer's ``recent`` filings cover a year at least (JPMorgan: only that, 26,000 filings a year); older ones are
in pages of their own, read where MAX_PAGES reach back far enough, else (banks, issuers of many notes) the 8-Ks the
full-text search (``efts.sec.gov``) finds for the company: their date only ("2019-04-12"). New reports: every
EARN_SCAN the full-text search for the 8-Ks filed since the last look; a company with a 2.02 not known yet is read
again (the time is only in its own answer). Companies filing 6-K / 20-F (most foreign ones) have none. Given to
clients by GetEarnings (feature "earnings").
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from ..protocol import ASSET_SECTORS   # noqa: F401  (the sectors this module gives)

TICKERS_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
COMPANY_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
PAGE_URL = "https://data.sec.gov/submissions/{name}"       # a company's older filings (``filings.files``)
EFTS_URL = "https://efts.sec.gov/LATEST/search-index"      # the full-text search (its hits: form, items, date)
EFTS_PAGE = 100                           # hits per search page (the most it gives)
EFTS_MAX = 10_000                         # hits it pages through at most
EARN_YEARS = 10                           # reports kept this far back
MAX_PAGES = 3                             # older pages read for a company; more needed: the full-text search
EARN_SCAN = timedelta(minutes=30)         # the full-text search for new 8-Ks this often
EARN_SCAN_BACK = timedelta(days=3)        # the first look: this far back (later: from the last look's day on)
RETRIES = 2                               # a server error asked again this often
RETRY_PAUSE = 1.0                         # s before it is
NY = ZoneInfo("America/New_York")
AGENT = "Brackfast Gateway info@brackfast.io"     # the SEC asks for the program's name and a contact address
RATE = 8.0                                # requests a second at most (the SEC's limit: 10)
TIMEOUT = 30.0                            # s per request
TICKERS_KEEP = timedelta(days=1)
COMPANY_KEEP = timedelta(days=90)         # a company's SIC code is asked again after this (it rarely changes)
BACKOFF = timedelta(minutes=15)           # after the SEC refused or could not be reached
SAVE_EVERY = 200                          # companies: the file written meanwhile, so a stopped gateway keeps them
PROGRESS_EVERY = 5                        # a line in the log every SAVE_EVERY * this companies (1,000: some 2 min)

# SIC code ranges -> our sector, the first range that holds the code (so the exceptions come first)
_RANGES: tuple[tuple[int, int, str], ...] = (
	(6770, 6770, "blank_check"),          # blank checks: SPACs
	(6798, 6798, "real_estate"),          # REITs
	(2833, 2836, "health"),               # medicinal chemicals, pharmaceuticals, diagnostics, biologics
	(3841, 3851, "health"),               # medical, surgical, dental instruments, X-ray, ophthalmic goods
	(5047, 5047, "health"),               # medical and hospital equipment wholesale
	(5122, 5122, "health"),               # drugs wholesale
	(8731, 8731, "health"),               # commercial physical and biological research (biotech)
	(8000, 8099, "health"),               # health services
	(2840, 2844, "consumer_staples"),     # soaps, detergents, perfumes, cosmetics
	(2911, 2911, "energy"),               # petroleum refining
	(2990, 2999, "energy"),
	(3533, 3533, "energy"),               # oil and gas field machinery
	(4610, 4619, "energy"),               # pipelines
	(4920, 4925, "energy"),               # natural gas transmission
	(5171, 5172, "energy"),               # petroleum wholesale
	(1200, 1399, "energy"),               # coal, oil and gas
	(1531, 1531, "consumer_discretionary"),   # operative builders (home builders)
	(3630, 3639, "consumer_discretionary"),   # household appliances
	(3651, 3652, "consumer_discretionary"),   # household audio and video, records
	(3710, 3716, "consumer_discretionary"),   # motor vehicles, parts, motor homes
	(3751, 3751, "consumer_discretionary"),   # motorcycles, bicycles
	(3570, 3579, "technology"),           # computers and office machines
	(3600, 3699, "technology"),           # electronic and electrical equipment, semiconductors
	(3820, 3829, "technology"),           # measuring and controlling instruments
	(7370, 7379, "technology"),           # software, data processing, computer services
	(4800, 4899, "communication"),        # telephone, radio and TV broadcasting, cable
	(2710, 2799, "communication"),        # newspapers, books, publishing
	(7810, 7849, "communication"),        # motion pictures, video
	(4900, 4919, "utilities"),            # electric
	(4930, 4949, "utilities"),            # combined, gas distribution, water
	(4960, 4999, "utilities"),            # steam, cogeneration
	(6500, 6599, "real_estate"),
	(6000, 6799, "financial"),            # banks, credit, brokers, insurance, holding and investment offices
	(100, 999, "consumer_staples"),       # agriculture, fishing
	(2000, 2199, "consumer_staples"),     # food, beverages, tobacco
	(5140, 5149, "consumer_staples"),     # groceries wholesale
	(5180, 5182, "consumer_staples"),     # beer, wine wholesale
	(5400, 5499, "consumer_staples"),     # food stores
	(5912, 5912, "consumer_staples"),     # drug stores
	(5331, 5331, "consumer_staples"),     # variety stores (Walmart, Costco, Target, dollar stores)
	(5399, 5399, "consumer_staples"),     # other general merchandise
	(1000, 1199, "materials"),            # metal mining
	(1400, 1499, "materials"),            # other minerals
	(2400, 2499, "materials"),            # lumber and wood
	(2600, 2699, "materials"),            # paper
	(2800, 2899, "materials"),            # chemicals
	(3000, 3099, "materials"),            # rubber, plastics
	(3200, 3399, "materials"),            # stone, clay, glass, concrete; primary metals
	(2200, 2399, "consumer_discretionary"),   # textiles, apparel
	(2500, 2599, "consumer_discretionary"),   # furniture
	(3100, 3199, "consumer_discretionary"),   # leather goods
	(3900, 3999, "consumer_discretionary"),   # jewelry, toys, sporting goods
	(5200, 5999, "consumer_discretionary"),   # retail, restaurants
	(7000, 7299, "consumer_discretionary"),   # hotels, personal services
	(7500, 7599, "consumer_discretionary"),   # auto repair and rental
	(7900, 7999, "consumer_discretionary"),   # amusement and recreation
	(8200, 8299, "consumer_discretionary"),   # education
	(1500, 1799, "industrial"),           # construction
	(3400, 3599, "industrial"),           # fabricated metal, machinery
	(3700, 3899, "industrial"),           # aircraft, ships, rail, defense; instruments
	(4000, 4799, "industrial"),           # transportation
	(4950, 4959, "industrial"),           # waste management
	(5000, 5199, "industrial"),           # wholesale
	(7300, 7399, "industrial"),           # business services
	(8700, 8799, "industrial"),           # engineering, accounting, management services
)


def sector_of(sic: str | int) -> str:
	"""Our sector for a SIC code ("3674" -> "technology"); "other" for a code in none of the ranges, "" for none."""
	try:
		code = int(sic)
	except (TypeError, ValueError):
		return ""
	if code <= 0:
		return ""
	for lo, hi, sector in _RANGES:
		if lo <= code <= hi:
			return sector
	return "other"


def sec_symbol(ticker: str) -> str:
	"""The SEC's ticker as Alpaca writes it: a share class with a dot ("BRK-B" -> "BRK.B")."""
	return ticker.strip().upper().replace("-", ".")


def parse_tickers(data: Any) -> dict[str, int]:
	"""``company_tickers_exchange.json`` -> symbol -> CIK (OTC ones left out: no listed asset has them)."""
	fields = data.get("fields") or []
	try:
		at_cik, at_ticker, at_exchange = fields.index("cik"), fields.index("ticker"), fields.index("exchange")
	except ValueError:
		return {}
	out: dict[str, int] = {}
	for row in data.get("data") or ():
		try:
			if row[at_exchange] == "OTC" or not row[at_ticker]:
				continue
			out.setdefault(sec_symbol(row[at_ticker]), int(row[at_cik]))
		except (IndexError, TypeError, ValueError):
			continue
	return out


def ny_text(accepted: str) -> str:
	"""The SEC's ``acceptanceDateTime`` ("2026-11-02T21:30:23.000Z", UTC) as New York's "2026-11-02 16:30"; ""
	unreadable."""
	try:
		t = datetime.fromisoformat(str(accepted).replace("Z", "+00:00"))
	except ValueError:
		return ""
	if t.tzinfo is None:
		t = t.replace(tzinfo=timezone.utc)
	return t.astimezone(NY).strftime("%Y-%m-%d %H:%M")


def earnings_reports(filings: dict) -> list[tuple[str, str]]:
	"""A submissions answer's table of filings (``filings.recent``, or an older page) -> (when, accession number) of
	its 8-Ks with item 2.02 (amendments, 8-K/A, left out: the report came before)."""
	forms = filings.get("form") or []
	items = filings.get("items") or []
	accepted = filings.get("acceptanceDateTime") or []
	numbers = filings.get("accessionNumber") or []
	dates = filings.get("filingDate") or []
	out = []
	for i, form in enumerate(forms):
		try:
			if form != "8-K" or "2.02" not in str(items[i]).split(","):
				continue
			out.append((ny_text(accepted[i]) or str(dates[i]), str(numbers[i])))
		except IndexError:
			continue
	return out


def older_pages(data: dict, since: str) -> list[str] | None:
	"""The names of a company's older pages of filings that reach back to ``since`` (an ISO date): [] when the recent
	ones do or there are none; None: more than MAX_PAGES (the full-text search then)."""
	filings = data.get("filings") or {}
	dates = (filings.get("recent") or {}).get("filingDate") or []
	files = filings.get("files") or []
	if not files or (dates and min(dates) <= since):
		return []
	pages = [str(f.get("name")) for f in files if str(f.get("filingTo", "")) >= since and f.get("name")]
	return pages if len(pages) <= MAX_PAGES else None


def efts_url(start: date, end: date, offset: int = 0, cik: int | None = None) -> str:
	"""A full-text search for forms 8-K filed from ``start`` to ``end`` (one company's: ``cik``), from hit ``offset``."""
	params: dict[str, Any] = {"forms": "8-K", "dateRange": "custom", "startdt": start.isoformat(), "enddt": end.isoformat()}
	if cik is not None:
		params["ciks"] = f"{cik:010d}"
	if offset:
		params["from"] = offset
	return EFTS_URL + "?" + urlencode(params)


def efts_reports(answer: Any) -> tuple[list[tuple[int, str, str]], int]:
	"""A full-text search's page -> ((CIK, date filed, accession number) of its 8-Ks with item 2.02, its hits in all)."""
	hits = (answer or {}).get("hits") or {}
	try:
		total = int((hits.get("total") or {}).get("value", 0))
	except (TypeError, ValueError, AttributeError):
		total = 0
	out = []
	for hit in hits.get("hits") or ():
		source = hit.get("_source") or {}
		if source.get("form") != "8-K" or "2.02" not in (source.get("items") or []):
			continue
		try:
			cik = int((source.get("ciks") or [""])[0])
		except (TypeError, ValueError):
			continue
		number = source.get("adsh") or str(hit.get("_id", "")).split(":")[0]
		if number:
			out.append((cik, str(source.get("file_date", "")), str(number)))
	return out, total


class Refused(Exception):
	"""The SEC answered 403 / 429: it wants no more requests for a while."""


class Missing(Exception):
	"""The SEC has no such file (404)."""


async def http_json(session: Any, url: str) -> Any:
	async with session.get(url) as response:
		if response.status in (403, 429):
			raise Refused(f"{response.status} {response.reason}")
		if response.status == 404:
			raise Missing(url)
		response.raise_for_status()
		return json.loads(await response.read())


def _session() -> Any:
	import aiohttp
	return aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=TIMEOUT),
		headers={"User-Agent": AGENT, "Accept-Encoding": "gzip, deflate"})


class Sectors:
	"""Symbol -> (sector, industry) and its company's earnings reports, filled in the background (``want``) and kept
	in ``file``. ``version`` grows with every change, so a list built from it can tell it is old."""

	def __init__(self, file: Path | None, *, get: Callable[[Any, str], Awaitable[Any]] = http_json,
			session: Callable[[], Any] = _session, clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
			log: logging.Logger | None = None, rate: float = RATE, enabled: bool = True) -> None:
		self.file = file
		self.enabled = enabled                            # False: nothing asked (tests, a source without the SEC)
		self.get = get
		self.session = session
		self.clock = clock
		self.log = log or logging.getLogger("brackfast_gateway.sectors")
		self.rate = rate
		self.version = 0
		self.tickers: dict[str, int] = {}                 # symbol -> CIK
		self.tickers_asked: datetime | None = None
		self.companies: dict[int, tuple[str, str, datetime]] = {}    # CIK -> (SIC, its title, when asked)
		self.reports: dict[int, list[tuple[str, str]]] = {}          # CIK -> its 8-K 2.02s: (when, accession), oldest first
		self.scanned: datetime | None = None              # the full-text search's last look for new reports
		self._fresh: set[int] = set()                     # companies with a report the last look found: read again
		self._task: asyncio.Task | None = None
		self._wanted: set[str] = set()
		self._not_before: datetime | None = None          # after a refusal / no connection: BACKOFF
		self._last = 0.0                                  # the last request's time (monotonic): RATE
		self._load()
		if enabled:                                       # (the log says where the sectors stand: asked for 2026-12-04)
			if self.companies:
				newest = max(v[2] for v in self.companies.values())
				self.log.info("sectors: %d companies kept from SEC EDGAR in %s (newest read %s), %d earnings reports",
					len(self.companies), self.file, newest.strftime("%Y-%m-%d"), self.report_count())
			else:
				self.log.info("sectors: none kept yet (%s): read from SEC EDGAR in the background after the start, "
					"the first time about 15 minutes", self.file)

	@property
	def busy(self) -> bool:
		"""Reading from the SEC now."""
		return self._task is not None and not self._task.done()

	def summary(self, symbols: list[str]) -> str:
		"""For the log: how many of these symbols have a sector."""
		known = sum(1 for s in symbols if self.of(s)[0])
		return (f"{known} of {len(symbols)} assets (ETFs left out) have a sector, {len(self.companies)} companies kept, "
			f"{self.report_count()} earnings reports")

	def report_count(self) -> int:
		return sum(len(r) for r in self.reports.values())

	def file_size(self) -> int:
		"""The file's bytes (0: none)."""
		try:
			return self.file.stat().st_size if self.file is not None else 0
		except OSError:
			return 0

	# -- what the clients get -------------------------------------------------------

	def of(self, symbol: str) -> tuple[str, str]:
		"""(sector, industry) of a symbol; ("", "") not known (yet)."""
		cik = self.tickers.get(symbol)
		company = self.companies.get(cik) if cik is not None else None
		if company is None or not company[0]:
			return "", ""
		return sector_of(company[0]), company[1]

	def earnings(self, symbols: list[str]) -> dict[str, list[str]]:
		"""Symbol -> its company's earnings reports, oldest first, each New York's "2026-11-02 16:30" (the date alone
		where the time is not known); the symbols given (none: every listed one whose company has been read)."""
		out: dict[str, list[str]] = {}
		for symbol in symbols or sorted(self.tickers):
			cik = self.tickers.get(symbol)
			if cik is not None and cik in self.reports:
				out[symbol] = [when for when, _number in self.reports[cik]]
		return out

	def clear(self) -> None:
		"""Everything read from the SEC forgotten and the file removed (the gateway window's Cache tab): read anew."""
		if self._task is not None and not self._task.done():
			self._task.cancel()
		self.tickers, self.tickers_asked, self.companies, self.reports, self.scanned = {}, None, {}, {}, None
		self._fresh, self._not_before = set(), None
		self.version += 1
		if self.file is not None:
			try:
				self.file.unlink(missing_ok=True)
			except OSError as exc:
				self.log.warning("sectors: %s not removed: %s", self.file, exc)
		self.log.info("sectors: what was read from SEC EDGAR cleared, read again in the background")
		if self._wanted:
			self.want(sorted(self._wanted))

	def want(self, symbols: list[str]) -> None:
		"""The symbols whose companies should be known: fetched in the background (one task at a time) what is
		missing or older than COMPANY_KEEP, the ticker list when older than TICKERS_KEEP, and every EARN_SCAN the new
		earnings reports."""
		self._wanted = set(symbols)
		if not self.enabled:
			return
		if self._task is not None and not self._task.done():
			return
		if self._not_before is not None and self.clock() < self._not_before:
			return
		if not self._due():
			return
		self._task = asyncio.get_running_loop().create_task(self._fill())

	def _due(self) -> bool:
		now = self.clock()
		if self.tickers_asked is None or now - self.tickers_asked >= TICKERS_KEEP:
			return True
		return bool(self._needed(now)) or self._scan_due(now)

	def _scan_due(self, now: datetime) -> bool:
		return bool(self.reports) and (self.scanned is None or now - self.scanned >= EARN_SCAN)

	def _needed(self, now: datetime) -> list[int]:
		ciks = {self.tickers[s] for s in self._wanted if s in self.tickers}
		return sorted(c for c in ciks if c not in self.companies or c not in self.reports or c in self._fresh
			or now - self.companies[c][2] >= COMPANY_KEEP)

	async def _ask(self, session: Any, url: str) -> Any:
		"""A request at RATE at most; a server error (5xx) asked again RETRIES times, RETRY_PAUSE apart (the full-text
		search answers 500 now and then, the same page a moment later)."""
		for attempt in range(RETRIES + 1):
			wait = self._last + 1.0 / self.rate - time.monotonic()
			if wait > 0:
				await asyncio.sleep(wait)
			self._last = time.monotonic()
			try:
				return await self.get(session, url)
			except (Refused, Missing):
				raise
			except Exception as exc:
				if attempt == RETRIES or not 500 <= (getattr(exc, "status", 0) or 0) < 600:
					raise
				await asyncio.sleep(RETRY_PAUSE)

	def _since(self) -> str:
		return (self.clock().astimezone(NY).date() - timedelta(days=round(365.25 * EARN_YEARS))).isoformat()

	async def _scan(self, session: Any, now: datetime) -> None:
		"""The 8-Ks filed since the last look (the full-text search): a company read before whose 2.02 is not known
		yet is read again (``_fresh``)."""
		today = now.astimezone(NY).date()
		start = (self.scanned or now - EARN_SCAN_BACK).astimezone(NY).date()
		known = {number for reports in self.reports.values() for _when, number in reports}
		offset, found = 0, 0
		while offset < EFTS_MAX:
			hits, total = efts_reports(await self._ask(session, efts_url(start, today, offset)))
			for cik, _day, number in hits:
				if cik in self.reports and number not in known:
					self._fresh.add(cik)
					found += 1
			offset += EFTS_PAGE
			if offset >= total:
				break
		self.scanned = now
		if found:
			self.log.info("sectors: %d new earnings reports found (8-K item 2.02), their companies read again", found)

	async def _company(self, session: Any, cik: int) -> None:
		"""A company's SIC code and earnings reports; the first time also its older ones (back to EARN_YEARS)."""
		try:
			data = await self._ask(session, COMPANY_URL.format(cik=cik))
		except Missing:
			self.companies[cik] = ("", "", self.clock())  # (asked again after COMPANY_KEEP)
			self.reports.setdefault(cik, [])
			self._fresh.discard(cik)
			return
		first = cik not in self.reports
		found = dict((number, when) for when, number in earnings_reports((data.get("filings") or {}).get("recent") or {}))
		if first:
			since = self._since()
			pages = older_pages(data, since)
			if pages is None:                         # (many filings: the full-text search, dates only)
				recent = (data.get("filings") or {}).get("recent", {}).get("filingDate") or [since]
				end = date.fromisoformat(min(recent))
				offset = 0
				while offset < EFTS_MAX:
					hits, total = efts_reports(await self._ask(session, efts_url(date.fromisoformat(since), end, offset, cik)))
					for hit_cik, day, number in hits:
						if hit_cik == cik:
							found.setdefault(number, day)
					offset += EFTS_PAGE
					if offset >= total:
						break
			else:
				for name in pages:
					page = await self._ask(session, PAGE_URL.format(name=name))
					for when, number in earnings_reports(page):
						found.setdefault(number, when)
		else:                                         # (the older ones kept; the recent ones as read now)
			for when, number in self.reports[cik]:
				found.setdefault(number, when)
		since = self._since()
		self.reports[cik] = sorted(((when, number) for number, when in found.items() if when[:10] >= since))
		self.companies[cik] = (str(data.get("sic") or ""), str(data.get("sicDescription") or ""), self.clock())
		self._fresh.discard(cik)

	async def _fill(self) -> None:
		started, fetched, failed, version, routine = time.monotonic(), 0, 0, self.version, []
		try:
			async with self.session() as session:
				now = self.clock()
				if self.tickers_asked is None or now - self.tickers_asked >= TICKERS_KEEP:
					tickers = parse_tickers(await self._ask(session, TICKERS_URL))
					if tickers:
						self.tickers, self.tickers_asked = tickers, now
						self.version += 1
						self.log.info("sectors: SEC ticker list read: %d listed symbols", len(tickers))
				if self._scan_due(now):
					try:
						await self._scan(session, now)
					except Refused:
						raise
					except Exception as exc:                  # (the companies go on; looked again after EARN_SCAN)
						self.scanned = now
						self.log.warning("sectors: the SEC's full-text search not read: %s", exc)
				needed = self._needed(now)
				routine = [c for c in needed if c not in self._fresh]   # (those a look found alone: no lines)
				if routine:
					new = sum(1 for c in needed if c not in self.companies)
					self.log.info("sectors: reading %d companies from SEC EDGAR in the background (%d new, %d renewed), "
						"about %.0f min", len(needed), new, len(needed) - new, len(needed) / self.rate / 60)
				for k, cik in enumerate(needed):
					try:
						await self._company(session, cik)
					except Refused:
						raise
					except Exception as exc:                  # one company: the others go on
						failed += 1
						if failed <= 3:
							self.log.warning("sectors: CIK %d not read: %s", cik, exc)
						continue
					fetched += 1
					self.version += 1
					if (k + 1) % SAVE_EVERY == 0:
						self._save()
						if (k + 1) % (SAVE_EVERY * PROGRESS_EVERY) == 0:
							left = (len(needed) - k - 1) / max(0.1, (k + 1) / (time.monotonic() - started))
							self.log.info("sectors: %d of %d companies read (%.0f %%), about %.0f min left", k + 1,
								len(needed), 100 * (k + 1) / len(needed), left / 60)
				if self.scanned is None and self.reports:     # (just read: the next look from now on)
					self.scanned = now
		except Refused as exc:
			self._not_before = self.clock() + BACKOFF
			self.log.warning("sectors: the SEC refused (%s) after %d companies, the rest in %d min", exc, fetched,
				BACKOFF.seconds // 60)
		except Exception as exc:
			self._not_before = self.clock() + BACKOFF
			self.log.warning("sectors: SEC EDGAR not read (%s) after %d companies, the rest in %d min", exc, fetched,
				BACKOFF.seconds // 60)
		else:
			if routine or failed:
				self.log.info("sectors: done: %d companies read from SEC EDGAR in %.1f min, %d failed; %s", fetched,
					(time.monotonic() - started) / 60, failed, self.summary(sorted(self._wanted)))
		finally:
			if self.version != version or self.scanned is not None:
				self._save()

	# -- the file -------------------------------------------------------------------

	def _load(self) -> None:
		if self.file is None or not self.file.is_file():
			return
		try:
			data = json.loads(self.file.read_bytes())
			asked = data.get("tickers_asked")
			self.tickers_asked = datetime.fromisoformat(asked) if asked else None
			self.tickers = {s: int(c) for s, c in (data.get("tickers") or {}).items()}
			self.companies = {int(c): (str(v[0]), str(v[1]), datetime.fromisoformat(v[2]))
				for c, v in (data.get("companies") or {}).items()}
			# (a file from before the earnings has none: every company read once more)
			self.reports = {int(c): [(str(w), str(n)) for w, n in v] for c, v in (data.get("reports") or {}).items()}
			scanned = data.get("scanned")
			self.scanned = datetime.fromisoformat(scanned) if scanned else None
			self.version += 1
		except (OSError, ValueError, TypeError, IndexError, AttributeError) as exc:
			self.log.warning("sectors: %s unreadable (%s), asked anew", self.file, exc)
			self.tickers, self.tickers_asked, self.companies, self.reports, self.scanned = {}, None, {}, {}, None

	def _save(self) -> None:
		if self.file is None:
			return
		data = {"tickers_asked": self.tickers_asked.isoformat() if self.tickers_asked else None,
			"tickers": self.tickers,
			"companies": {str(c): [v[0], v[1], v[2].isoformat()] for c, v in self.companies.items()},
			"reports": {str(c): [list(r) for r in v] for c, v in self.reports.items()},
			"scanned": self.scanned.isoformat() if self.scanned else None}
		try:
			self.file.parent.mkdir(parents=True, exist_ok=True)
			part = self.file.with_suffix(".part")
			part.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
			os.replace(part, self.file)
		except OSError as exc:
			self.log.warning("sectors: %s not written: %s", self.file, exc)
