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

Only results (asked for 2026-12-05): item 2.02 is also used for other things (``report_kind``), so each report's
filing is read (FILING_URL: its submission text, the 8-K and the opening of its press release, some 40 KB) and its
kind kept with it; a client gets the results (``sent_reports``). A new report is read when found, the ones kept (a
company's first reading, a file from before the kinds: KINDS_VERSION) in the background, newest first (``_classify``:
some 150,000 at first, about 5 h).
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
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
FILING_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{folder}/{number}.txt"   # a filing's documents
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
TEXTS_PROGRESS = 1_000                    # reports' texts: a line in the log every this many (some 2 min)
TEXTS_AT_ONCE = 12                        # reports' texts asked at once (each answer takes ~0.5 s, some seconds:
                                          # one at a time read 2 a second, 17 h for them all; at once RATE, ~4.5 h)
TEXT_ROUNDS = 3                           # texts not read (a timeout, a dropped connection): asked again this often
TEXT_ROUND_PAUSE = 30.0                   # s before each such round, at the end of the reading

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


# -- which 8-K 2.02s are results (asked for 2026-12-05) -----------------------------------------------------------
# Item 2.02 is used for more than the quarter's results: Tesla's deliveries release, slide decks for investors, call
# transcripts days after the results, preliminary results weeks before them, royalty trusts' monthly distributions.
# The items do not tell them apart; the 8-K's own text does ("released its financial results for the quarter ended
# September 30, 2026" against "published the press release which is attached hereto"). ``report_kind`` reads it.

_ABBREVIATIONS = re.compile(r"\b(Inc|Corp|Co|Cos|Ltd|Ltda|No|Nos|Mr|Ms|Mrs|Dr|Jr|Sr|St|Bros|Bancorp|Holdings|plc|"
	r"approx|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept?|Oct|Nov|Dec|[A-Z])\.(?=\s|,)")
_HEADING = re.compile(r"(?i)item\s*2\.02\s*\.?\s*(:|-|–|—)?\s*(results\s+(of|from)\s+operations\s+and\s+financial\s+condition\.?)?")
_NEXT_ITEM = re.compile(r"\b(item|Item|ITEM)\s*\d{1,2}\s*\.\s*\d\d\s*\.?\s*(:|-|–|—)?\s*[A-Z][A-Za-z]|\bSIGNATURES?\b|"
	r"\bSignatures?\s+Pursuant\b")
_CROSS = re.compile(r"(?i)\b(set\s+forth|included|contained|reported|disclosed|described)\s+(under|in)\s+item\b|"
	r"\bitem\s*\d\.\d\d\s+(of\s+this|above|below|hereof)|\bincorporated\s+(herein|into\s+this\s+item)\s+by\s+reference\s*\.?$")
_PERIOD = re.compile(r"(?i)\b(quarters?|quarterly|Q[1-4]|[1-4]Q\s?\d{2}|(fiscal|full|calendar)[- ]years?|years?\s+(ended|"
	r"ending|end)|(three|six|nine|twelve|thirteen|twenty[- ]six|thirty[- ]nine|fifty[- ]two|fifty[- ]three|3|6|9|12|13|"
	r"26|39|52|53)[- ](months|weeks)|periods?\s+ended|fiscal\s+(19|20)\d\d|(first|second)\s+half|half[- ]year|"
	r"annual\s+results|interim\s+results)\b")
_RESULTS = re.compile(r"(?i)\b(results|earnings|financial\s+performance|financial\s+information|net\s+income|net\s+loss)\b")
_YEAR_RESULTS = re.compile(r"(?i)\b(19|20)\d\d\s+(\w+\s+){0,2}(results|earnings)\b")
_PRELIMINARY = re.compile(r"(?i)\bpreliminary\b|\b(expected|estimated|anticipated|projected)\s+(\w+\s+){0,3}(results|"
	r"revenues?|earnings|net\s+(income|loss))\b")
_AROUND = re.compile(r"(?i)\b(conference\s+call|earnings\s+call|teleconference|webcast|transcript|presentation|slides?|"
	r"investor\s+(day|meeting|conference)|prepared\s+remarks|supplementa(l|ry)\s+materials?)\b")
_RELEASE = re.compile(r"(?i)\b(press\s+release|news\s+release|earnings\s+release|shareholder\s+letter|letter\s+to\s+"
	r"(share|stock)holders|update)\b")
_ANNOUNCES = re.compile(r"(?i)\b(reports?|reported|announces?|announced|posts?|posted|releases?|released)\s+"
	r"((?!(will|to)\b)[\w’'&,-]+\s+){0,8}?(financial\s+)?(results|earnings)\b")    # (no "." in it: one sentence)
_HEADLINE = re.compile(r"(?i)\b(first|second|third|fourth|Q[1-4]|[1-4]Q)\s+(fiscal\s+)?(quarter\s+)?(and\s+full[- ]year\s+)?"
	r"(fiscal\s+)?(19|20)\d\d\s+(financial\s+)?(update|results|earnings)\b")
_NOT_YET = re.compile(r"(?i)\b(will|to|plans?\s+to|expects?\s+to|(when|once|until|after|before)\s+(we|it|the\s+"
	r"company))\s*$")
_SCHEDULE = re.compile(r"(?i)\b(date|dates|schedules?|scheduled|conference|call|webcast|timing|calendar)\b")
KINDS = ("results", "preliminary", "other", "unknown")   # "": not read yet; "unknown": its text could not be had
KINDS_VERSION = 1                         # the rules' version: a file of another one has its kinds read again
FOLLOW_DAYS = 7                           # a results report this soon after another is about the same (a call's
                                          # transcript, its slides): left out
PRELIMINARY_DAYS = 45                     # preliminary results with results this soon after: left out (else they are
                                          # the company's report: Viavi, Harmonic call theirs "preliminary")
DOC_BYTES = 1_500_000                     # a filing's text read at most this far
EXHIBIT_BYTES = 60_000                    # of its press release (exhibit 99) this much (its opening decides)
EXHIBIT_TEXT = 800                        # characters of the press release's text looked at (its opening)
HEADLINE_TEXT = 400                       # of them its headline's ("Tesla Third Quarter 2018 Update")


def plain_text(raw: str) -> str:
	"""A filing's document (HTML or plain text) as one line of text."""
	t = re.sub(r"(?is)<(script|style|head)\b.*?</\1\s*>", " ", raw)
	t = re.sub(r"(?s)<[^>]+>", " ", t)
	t = html.unescape(t).replace("\xa0", " ").replace("\u200b", " ")
	return re.sub(r"\s+", " ", t).strip()


def documents(raw: str) -> tuple[str, str]:
	"""A submission's text file (``<accession>.txt``, maybe cut short) -> (its first document: the 8-K itself, its
	first exhibit 99: the press release, "" none), each still HTML; a document alone: (it, "")."""
	parts = raw.split("<DOCUMENT>")
	if len(parts) < 2:
		return raw, ""

	def text(part: str) -> str:
		start = part.find("<TEXT>")
		end = part.find("</TEXT>", start + 1)
		return part[start + 6:end if end > 0 else len(part)] if start >= 0 else part

	exhibit = next((p for p in parts[2:] if re.search(r"<TYPE>\s*EX-99", p)), "")
	return text(parts[1]), text(exhibit) if exhibit else ""


def enough(raw: bytes) -> bool:
	"""Whether a submission's text read so far holds what ``documents`` needs (the 8-K and its press release's
	opening, or the end): no more is read."""
	if b"</SEC-DOCUMENT>" in raw or len(raw) >= DOC_BYTES:
		return True
	at = raw.find(b"<TYPE>EX-99")
	return at >= 0 and len(raw) - at >= EXHIBIT_BYTES


def item_202(text: str) -> str:
	"""Item 2.02's paragraph of an 8-K's text (without its heading); where it only points at another item (``The
	information set forth under Item 7.01 ...``) the text from it on; none found: all of it."""
	m = _HEADING.search(text)
	if m is None:
		return text
	rest = text[m.end():]
	end = _NEXT_ITEM.search(rest)
	part = rest[:end.start()] if end else rest
	if _CROSS.search(rest[:end.start() + 12] if end else rest) or len(part.strip()) < 25:
		return rest
	return part


def sentences(text: str) -> list[str]:
	"""The text's sentences (``Inc.``, ``U.S.``, ``Sept.`` not taken for an end)."""
	return [s for s in re.split(r"(?<=[.!?])\s+(?=[A-Z\"“(])", _ABBREVIATIONS.sub(r"\1", text)) if s.strip()]


def deciding(text: str) -> tuple[str, str] | None:
	"""The first sentence that speaks of results for a period, and what it says: "preliminary" ("preliminary" /
	"expected" in it), "other" (a call, a presentation, a transcript before the results it speaks of, without a
	release in it: "held a conference call to announce results", not "Announces Results ... to Host Conference
	Call") or "results"; None: no such sentence."""
	for s in sentences(text):
		results = _RESULTS.search(s) if _PERIOD.search(s) else None
		results = results or _YEAR_RESULTS.search(s)
		if results is None:
			continue
		if _PRELIMINARY.search(s):
			return "preliminary", s
		around = _AROUND.search(s)
		if around is not None and around.start() <= results.start() and not _RELEASE.search(s):
			return "other", s
		return "results", s
	return None


def exhibit_kind(text: str) -> str | None:
	"""A press release's opening (its headline, its first sentence) -> "results" where it announces results for a
	period ("ChoiceOne Financial Reports First Quarter 2025 Results", "NVIDIA Announces Financial Results for Third
	Quarter"), "preliminary" where those are preliminary; None: it does not (Tesla's "In the fourth quarter, we
	produced ... helped us achieve these results", "Tesla will post its financial results for the third quarter", a
	date or a call announced)."""
	for m in _ANNOUNCES.finditer(text):
		if _NOT_YET.search(text[max(0, m.start() - 24):m.start()]):
			continue
		span = text[m.start():m.end() + 50]
		if not (_PERIOD.search(span) or re.search(r"\b(19|20)\d\d\b", span)) or _SCHEDULE.search(text[m.start():m.end()]):
			continue
		return "preliminary" if _PRELIMINARY.search(text[max(0, m.start() - 40):m.end()]) else "results"
	for m in _HEADLINE.finditer(text[:HEADLINE_TEXT]):   # ("Tesla Third Quarter 2018 Update")
		before = text[max(0, m.start() - 40):m.start()]
		if _SCHEDULE.search(before) or _NOT_YET.search(before[-16:]) or re.search(r"(?i)\b(discuss|host)\w*\s*$", before):
			continue
		return "preliminary" if _PRELIMINARY.search(before + m.group(0)) else "results"
	return None


def report_kind(text: str, exhibit: str = "") -> str:
	"""An 8-K's text (``plain_text``) and its press release's (exhibit 99) -> "results" (the quarter's or the year's
	results), "preliminary" (results or revenue before the report, or a company's name for its report: see
	``sent_reports``) or "other" (deliveries, slides, a call's transcript, distributions, cash as of a day). Its Item
	2.02 decides (``deciding``); where it says nothing of the kind ("issued the press release attached as Exhibit
	99.1"), the press release's opening (``exhibit_kind``, stricter); neither: other."""
	found = deciding(item_202(text))
	if found:
		return found[0]
	return (exhibit_kind(exhibit[:EXHIBIT_TEXT]) if exhibit else None) or "other"


def kind_of_filing(raw: str) -> str:
	"""A submission's text file (as read: ``enough``) -> its ``report_kind``."""
	main, exhibit = documents(raw)
	return report_kind(plain_text(main), plain_text(exhibit) if exhibit else "")


def filing_url(cik: int, number: str) -> str:
	"""A filing's submission text file (all its documents, the 8-K first)."""
	return FILING_URL.format(cik=cik, folder=number.replace("-", ""), number=number)


def _day(when: str) -> date | None:
	try:
		return date.fromisoformat(when[:10])
	except ValueError:
		return None


def sent_reports(reports: list[tuple[str, str, str]]) -> list[str]:
	"""A company's reports (when, accession, kind), oldest first -> those a client gets: results; preliminary ones
	without results PRELIMINARY_DAYS after them (their report then); a report FOLLOW_DAYS or less after the one before
	left out; those not read yet ("") or unreadable ("unknown") as before; others not."""
	results = [d for w, _n, k in reports if k == "results" and (d := _day(w)) is not None]
	out: list[str] = []
	last: date | None = None
	for when, _number, kind in reports:
		day = _day(when)
		if kind == "other":
			continue
		if kind == "preliminary" and (day is None or any(0 < (r - day).days <= PRELIMINARY_DAYS for r in results)):
			continue
		if kind in ("results", "preliminary") and day is not None:
			if last is not None and (day - last).days <= FOLLOW_DAYS:
				continue
			last = day
		out.append(when)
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


async def http_text(session: Any, url: str) -> str:
	"""A filing's submission text file, read only as far as ``enough``."""
	async with session.get(url) as response:
		if response.status in (403, 429):
			raise Refused(f"{response.status} {response.reason}")
		if response.status == 404:
			raise Missing(url)
		response.raise_for_status()
		raw = b""
		async for chunk in response.content.iter_chunked(65536):
			raw += chunk
			if enough(raw):
				break
		return raw.decode("utf-8", "replace")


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
			get_text: Callable[[Any, str], Awaitable[str]] = http_text, session: Callable[[], Any] = _session, clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
			log: logging.Logger | None = None, rate: float = RATE, enabled: bool = True) -> None:
		self.file = file
		self.enabled = enabled                            # False: nothing asked (tests, a source without the SEC)
		self.get = get
		self.get_text = get_text
		self.session = session
		self.clock = clock
		self.log = log or logging.getLogger("brackfast_gateway.sectors")
		self.rate = rate
		self.version = 0
		self.tickers: dict[str, int] = {}                 # symbol -> CIK
		self.tickers_asked: datetime | None = None
		self.companies: dict[int, tuple[str, str, datetime]] = {}    # CIK -> (SIC, its title, when asked)
		self.reports: dict[int, list[tuple[str, str, str]]] = {}     # CIK -> its 8-K 2.02s: (when, accession, kind:
		                                                  # KINDS, "" not read yet), oldest first
		self.scanned: datetime | None = None              # the full-text search's last look for new reports
		self._fresh: set[int] = set()                     # companies with a report the last look found: read again
		self._task: asyncio.Task | None = None
		self._wanted: set[str] = set()
		self._not_before: datetime | None = None          # after a refusal / no connection: BACKOFF
		self._last = 0.0                                  # the last request's time (monotonic): RATE
		self._counts: tuple[int, float, int, int, int] | None = None   # (version, when, texts read, reports, results)
		self._reading: tuple[float, int, int] | None = None  # while texts are read: (started, done, to do)
		self._load()
		if enabled:                                       # (the log says where the sectors stand: asked for 2026-12-04)
			if self.companies:
				newest = max(v[2] for v in self.companies.values())
				self.log.info("sectors: %d companies kept from SEC EDGAR in %s (newest read %s), %d earnings reports "
					"(8-K item 2.02), %d of them results; their texts %s", len(self.companies), self.file,
					newest.strftime("%Y-%m-%d"), self.report_count(), self.report_count("results"), self.texts_text())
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
			f"{self.report_count()} earnings reports ({self.report_count('results')} results)")

	def report_count(self, kind: str | None = None) -> int:
		"""The 8-K 2.02s kept (of this kind)."""
		if kind is None:
			return sum(len(r) for r in self.reports.values())
		return sum(1 for r in self.reports.values() for _w, _n, k in r if k == kind)

	def texts(self) -> tuple[int, int, int]:
		"""(reports whose text has been read, reports kept, results): worked out again at most every 2 s while they
		change (the Cache tab asks four times a second)."""
		c = self._counts
		if c is None or (c[0] != self.version and time.monotonic() - c[1] >= 2.0):
			read = total = results = 0
			for reports in self.reports.values():
				for _w, _n, kind in reports:
					total += 1
					read += bool(kind)
					results += kind == "results"
			c = self._counts = (self.version, time.monotonic(), read, total, results)
		return c[2], c[3], c[4]

	def texts_left(self) -> float | None:
		"""While the reports' texts are read: about how many seconds are left (None: not reading, or too early)."""
		if self._reading is None:
			return None
		started, done, todo = self._reading
		if done < 20:
			return None
		return (todo - done) * (time.monotonic() - started) / done

	def texts_text(self) -> str:
		"""For the log and the Cache tab: "45,000 of 125,469 read (36 %), about 3.4 h left"."""
		read, total, _results = self.texts()
		if not total or read == total:
			return "all read" if total else "none kept"
		left = self.texts_left()
		after = "" if left is None else (f", about {left / 3600:.1f} h left" if left >= 5400 else
			f", about {max(1, round(left / 60))} min left")
		return f"{read:,} of {total:,} read ({100 * read // total} %){after}"    # (100 % only when all are)

	def _pending(self) -> list[tuple[str, int, str]]:
		"""The reports whose text has not been read yet: (when, CIK, accession), the newest first."""
		return sorted(((w, c, n) for c, r in self.reports.items() for w, n, k in r if not k), reverse=True)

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
		where the time is not known): its results only (``sent_reports``); the symbols given (none: every listed one
		whose company has been read)."""
		out: dict[str, list[str]] = {}
		sent: dict[int, list[str]] = {}
		for symbol in symbols or sorted(self.tickers):
			cik = self.tickers.get(symbol)
			if cik is not None and cik in self.reports:
				if cik not in sent:
					sent[cik] = sent_reports(self.reports[cik])
				out[symbol] = list(sent[cik])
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
		return bool(self._needed(now)) or self._scan_due(now) or any(not k for r in self.reports.values()
			for _w, _n, k in r)

	def _scan_due(self, now: datetime) -> bool:
		return bool(self.reports) and (self.scanned is None or now - self.scanned >= EARN_SCAN)

	def _needed(self, now: datetime) -> list[int]:
		ciks = {self.tickers[s] for s in self._wanted if s in self.tickers}
		return sorted(c for c in ciks if c not in self.companies or c not in self.reports or c in self._fresh
			or now - self.companies[c][2] >= COMPANY_KEEP)

	async def _ask(self, session: Any, url: str, text: bool = False) -> Any:
		"""A request at RATE at most; a server error (5xx) asked again RETRIES times, RETRY_PAUSE apart (the full-text
		search answers 500 now and then, the same page a moment later)."""
		for attempt in range(RETRIES + 1):
			# (a slot reserved before waiting: requests asked at once, the texts', still start RATE a second at most)
			now = time.monotonic()
			slot = max(now, self._last + 1.0 / self.rate)
			self._last = slot
			if slot > now:
				await asyncio.sleep(slot - now)
			try:
				return await (self.get_text if text else self.get)(session, url)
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
		known = {number for reports in self.reports.values() for _when, number, _kind in reports}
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
		"""A company's SIC code and earnings reports; the first time also its older ones (back to EARN_YEARS). Those
		found for a company read before (new ones) are classified at once (``_kind``), the first time's in the
		background (``_classify``)."""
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
			for when, number, _kind in self.reports[cik]:
				found.setdefault(number, when)
		kinds = {number: kind for _when, number, kind in self.reports.get(cik, ())}
		since = self._since()
		if not first:
			for number, when in found.items():
				if not kinds.get(number) and when[:10] >= since:
					kinds[number] = await self._kind(session, cik, number)
		self.reports[cik] = sorted(((when, number, kinds.get(number, "")) for number, when in found.items()
			if when[:10] >= since))
		self.companies[cik] = (str(data.get("sic") or ""), str(data.get("sicDescription") or ""), self.clock())
		self._fresh.discard(cik)

	async def _kind(self, session: Any, cik: int, number: str, errors: dict[str, list] | None = None) -> str:
		"""A report's kind from its filing's text (``kind_of_filing``); "unknown" where the SEC has no such file; ""
		when it could not be read now (asked again: ``_read_texts``), its error in ``errors`` (kind -> [count, an
		example])."""
		try:
			return kind_of_filing(await self._ask(session, filing_url(cik, number), text=True))
		except Missing:
			return "unknown"
		except Refused:
			raise
		except Exception as exc:
			self.log.debug("sectors: filing %s of CIK %d not read: %r", number, cik, exc)
			if errors is not None:
				why = type(exc).__name__ + (f" {exc.status}" if getattr(exc, "status", None) else "")
				seen = errors.setdefault(why, [0, f"{number} of CIK {cik}: {exc!r}"])
				seen[0] += 1
			return ""

	async def _classify(self, session: Any) -> None:
		"""The kept reports not read yet (those of a company's first reading, a file from before the kinds), the
		newest first, each its filing's text: some 150,000 at first, about 5 h at RATE, the log saying how far. A look
		for new reports when it is due goes first (EARN_SCAN), and the companies it found are read."""
		pending = self._pending()
		if not pending:
			return
		started, done, failed = time.monotonic(), 0, 0
		self._reading = (started, 0, len(pending))
		self.log.info("sectors: reading the text of %d earnings reports (8-K item 2.02) to keep only results, about "
			"%.1f h; their texts %s", len(pending), len(pending) / self.rate / 3600, self.texts_text())
		try:
			await self._read_texts(session, pending, started)
		finally:
			self._reading = None

	async def _read_texts(self, session: Any, pending: list[tuple[str, int, str]], started: float) -> None:
		"""TEXTS_AT_ONCE workers, each the next report when its last one is read (the requests still start RATE a
		second at most: ``_ask``); a look for new reports when it is due goes in between. Those not read (a timeout, a
		dropped connection) asked again at the end, TEXT_ROUNDS times, TEXT_ROUND_PAUSE apart, the log saying why."""
		counts = {"done": 0, "taken": 0}
		looking = [False]
		errors: dict[str, list] = {}

		async def look() -> None:
			now = self.clock()
			if looking[0] or not self._scan_due(now):
				return
			looking[0] = True
			try:
				try:
					await self._scan(session, now)
				except Refused:
					raise
				except Exception as exc:
					self.scanned = now
					self.log.warning("sectors: the SEC's full-text search not read: %s", exc)
				for fresh in sorted(self._fresh):
					try:
						await self._company(session, fresh)
					except Refused:
						raise
					except Exception as exc:
						self.log.warning("sectors: CIK %d not read: %s", fresh, exc)
						self._fresh.discard(fresh)
				self.version += 1
			finally:
				looking[0] = False

		async def read(items: list[tuple[str, int, str]], first: bool) -> list[tuple[str, int, str]]:
			"""The texts of ``items`` -> those not read now."""
			left = iter(enumerate(items))
			failed: list[tuple[str, int, str]] = []

			async def worker() -> None:
				for k, item in left:      # (one iterator: each report once)
					_when, cik, number = item
					await look()
					if first:
						counts["taken"] = max(counts["taken"], k + 1)
						self._reading = (started, counts["taken"], len(pending))
					if not any(r[1] == number and not r[2] for r in self.reports.get(cik) or ()):
						continue
					kind = await self._kind(session, cik, number, errors)
					if not kind:
						failed.append(item)
						continue
					reports = self.reports.get(cik) or []
					i = next((i for i, r in enumerate(reports) if r[1] == number), None)
					if i is None or reports[i][2]:
						continue
					reports[i] = (reports[i][0], number, kind)
					counts["done"] += 1
					self.version += 1
					if counts["done"] % SAVE_EVERY == 0:
						self._save()
					if counts["done"] % TEXTS_PROGRESS == 0:
						self._counts = None
						self.log.info("sectors: earnings reports' texts %s; %d results so far", self.texts_text(),
							self.texts()[2])

			workers = [asyncio.ensure_future(worker()) for _ in range(min(TEXTS_AT_ONCE, len(items)))]
			try:
				await asyncio.gather(*workers)
			finally:
				for w in workers:
					w.cancel()
			return failed

		def why() -> str:
			return "; ".join(f"{n} {kind} (e.g. {example})" for kind, (n, example) in
				sorted(errors.items(), key=lambda e: -e[1][0])[:3])

		failed = await read(pending, True)
		for attempt in range(TEXT_ROUNDS):
			if not failed:
				break
			self.log.info("sectors: %d earnings reports' texts not read (%s), asked again in %.0f s (%d of %d)",
				len(failed), why(), TEXT_ROUND_PAUSE, attempt + 1, TEXT_ROUNDS)
			errors.clear()
			await asyncio.sleep(TEXT_ROUND_PAUSE)
			failed = await read(sorted(failed, reverse=True), False)
		self._save()
		self._reading = None
		self._counts = None
		_read, total, results = self.texts()
		self.log.info("sectors: earnings reports' texts read in %.0f min: %d now; %s; %d of the %d reports kept are "
			"results", (time.monotonic() - started) / 60, counts["done"], self.texts_text(), results, total)
		if failed:
			self.log.warning("sectors: %d earnings reports' texts still not read (%s), asked again at the next "
				"reading (when the gateway's asset list is next asked for)", len(failed), why())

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
				await self._classify(session)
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
			# (a file from before the earnings has none: every company read once more; one from before the kinds
			# (KINDS_VERSION) has reports without: their texts read in the background)
			same = data.get("kinds_version") == KINDS_VERSION
			self.reports = {int(c): [(str(r[0]), str(r[1]), str(r[2]) if same and len(r) > 2 else "") for r in v]
				for c, v in (data.get("reports") or {}).items()}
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
			"scanned": self.scanned.isoformat() if self.scanned else None, "kinds_version": KINDS_VERSION}
		try:
			self.file.parent.mkdir(parents=True, exist_ok=True)
			part = self.file.with_suffix(".part")
			part.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
			os.replace(part, self.file)
		except OSError as exc:
			self.log.warning("sectors: %s not written: %s", self.file, exc)
