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
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

from ..protocol import ASSET_SECTORS   # noqa: F401  (the sectors this module gives)

TICKERS_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
COMPANY_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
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
	"""Symbol -> (sector, industry), filled in the background (``want``) and kept in ``file``. ``version`` grows with
	every change, so a list built from it can tell it is old."""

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
		self._task: asyncio.Task | None = None
		self._wanted: set[str] = set()
		self._not_before: datetime | None = None          # after a refusal / no connection: BACKOFF
		self._load()
		if enabled:                                       # (the log says where the sectors stand: asked for 2026-12-04)
			if self.companies:
				newest = max(v[2] for v in self.companies.values())
				self.log.info("sectors: %d companies kept from SEC EDGAR in %s (newest read %s)", len(self.companies),
					self.file, newest.strftime("%Y-%m-%d"))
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
		return f"{known} of {len(symbols)} assets (ETFs left out) have a sector, {len(self.companies)} companies kept"

	# -- what the assets get --------------------------------------------------------

	def of(self, symbol: str) -> tuple[str, str]:
		"""(sector, industry) of a symbol; ("", "") not known (yet)."""
		cik = self.tickers.get(symbol)
		company = self.companies.get(cik) if cik is not None else None
		if company is None or not company[0]:
			return "", ""
		return sector_of(company[0]), company[1]

	def want(self, symbols: list[str]) -> None:
		"""The symbols whose companies should be known: fetched in the background (one task at a time) what is
		missing or older than COMPANY_KEEP, and the ticker list when older than TICKERS_KEEP."""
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
		return bool(self._needed(now))

	def _needed(self, now: datetime) -> list[int]:
		ciks = {self.tickers[s] for s in self._wanted if s in self.tickers}
		return sorted(c for c in ciks if c not in self.companies or now - self.companies[c][2] >= COMPANY_KEEP)

	async def _fill(self) -> None:
		started, fetched, failed, version = time.monotonic(), 0, 0, self.version
		try:
			async with self.session() as session:
				now = self.clock()
				if self.tickers_asked is None or now - self.tickers_asked >= TICKERS_KEEP:
					tickers = parse_tickers(await self.get(session, TICKERS_URL))
					if tickers:
						self.tickers, self.tickers_asked = tickers, now
						self.version += 1
						self.log.info("sectors: SEC ticker list read: %d listed symbols", len(tickers))
				needed = self._needed(now)
				if needed:
					new = sum(1 for c in needed if c not in self.companies)
					self.log.info("sectors: reading %d companies from SEC EDGAR in the background (%d new, %d renewed), "
						"about %.0f min", len(needed), new, len(needed) - new, len(needed) / self.rate / 60)
				gap, last = 1.0 / self.rate, 0.0
				for k, cik in enumerate(needed):
					wait = last + gap - time.monotonic()
					if wait > 0:
						await asyncio.sleep(wait)
					last = time.monotonic()
					try:
						data = await self.get(session, COMPANY_URL.format(cik=cik))
						self.companies[cik] = (str(data.get("sic") or ""), str(data.get("sicDescription") or ""), self.clock())
					except Missing:
						self.companies[cik] = ("", "", self.clock())   # (asked again after COMPANY_KEEP)
					except Refused:
						raise
					except Exception as exc:                          # one company: the others go on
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
		except Refused as exc:
			self._not_before = self.clock() + BACKOFF
			self.log.warning("sectors: the SEC refused (%s) after %d companies, the rest in %d min", exc, fetched,
				BACKOFF.seconds // 60)
		except Exception as exc:
			self._not_before = self.clock() + BACKOFF
			self.log.warning("sectors: SEC EDGAR not read (%s) after %d companies, the rest in %d min", exc, fetched,
				BACKOFF.seconds // 60)
		else:
			if fetched or failed:
				self.log.info("sectors: done: %d companies read from SEC EDGAR in %.1f min, %d failed; %s", fetched,
					(time.monotonic() - started) / 60, failed, self.summary(sorted(self._wanted)))
		finally:
			if self.version != version:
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
			self.version += 1
		except (OSError, ValueError, TypeError, IndexError, AttributeError) as exc:
			self.log.warning("sectors: %s unreadable (%s), asked anew", self.file, exc)
			self.tickers, self.tickers_asked, self.companies = {}, None, {}

	def _save(self) -> None:
		if self.file is None:
			return
		data = {"tickers_asked": self.tickers_asked.isoformat() if self.tickers_asked else None,
			"tickers": self.tickers,
			"companies": {str(c): [v[0], v[1], v[2].isoformat()] for c, v in self.companies.items()}}
		try:
			self.file.parent.mkdir(parents=True, exist_ok=True)
			part = self.file.with_suffix(".part")
			part.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
			os.replace(part, self.file)
		except OSError as exc:
			self.log.warning("sectors: %s not written: %s", self.file, exc)
