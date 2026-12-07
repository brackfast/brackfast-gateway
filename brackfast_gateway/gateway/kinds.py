"""What kind of security a symbol is (AssetData.kind): stock, ETF, ETN, ADR, preferred, closed-end fund, unit, warrant,
right, note (listed debt: "... 7.125% Notes due 2031"); "": not known.

Alpaca's assets do not say (its ``class`` is "us_equity" for all of them, its ``attributes`` have no such flag). The
source is Nasdaq Trader's symbol directory, the listed US securities of every exchange, renewed each night:
``nasdaqlisted.txt`` (Nasdaq) and ``otherlisted.txt`` (NYSE, NYSE American, NYSE Arca, Cboe, IEX ...), each with
an ETF column Y / N; the other kinds from the security's name, which follows a fixed pattern there ("Apple Inc. -
Common Stock", "... - Warrant", "... American Depositary Shares", "... Preferred Stock"). A symbol the directory does
not have (OTC; a preferred share, which Nasdaq writes "ABR$D", Alpaca otherwise): its kind from Alpaca's name by the
same patterns, "" when nothing matches. Asked once with the assets and kept KEEP; when the directory cannot be
read, the names alone (logged).
"""
from __future__ import annotations

import logging
import re
from typing import Awaitable, Callable

from ..protocol import ASSET_KINDS as KINDS   # noqa: F401  (the kinds this module gives)

URLS = ("https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
	"https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt")
TIMEOUT = 20.0                       # s per file


# in this order: the first that matches the name (an ETN is often marked ETF in the directory; a unit's name
# mentions its warrant)
_PATTERNS = (
	("etn", re.compile(r"\bETNs?\b|exchange traded notes?", re.I)),
	("note", re.compile(r"\bnotes?\b.*\bdue\b|\bdebentures?\b|\b(senior|subordinated)\s+notes?\b", re.I)),
	("unit", re.compile(r"\bunits?\b", re.I)),
	("warrant", re.compile(r"\bwarrants?\b", re.I)),
	("right", re.compile(r"(-|\s)\s*rights?\s*$|\brights?,? each\b", re.I)),
	("preferred", re.compile(r"\bpreferred\b|\bpfd\b", re.I)),
	("adr", re.compile(r"\bdepositar[yi]\s+(shares?|receipts?)\b|\bADSs?\b|\bADRs?\b", re.I)),
	("fund", re.compile(r"\bclosed[- ]end fund\b|\bfund\b", re.I)),
)
_ETF = re.compile(r"\bETF\b|exchange[- ]traded fund", re.I)


def from_name(name: str, etf: bool = False) -> str:
	"""A security's kind from its name (``etf``: the directory says it is one): the first pattern that matches,
	else "etf" for an ETF, "stock" for a name that says it is shares, "" when nothing does."""
	if not name:
		return ""
	for kind, pattern in _PATTERNS:
		if kind == "fund" and (etf or _ETF.search(name)):
			continue                             # an ETF's name has "Fund" in it often
		if kind == "unit" and re.search(r"\bL\.?P\.?\b", name):
			continue                             # a partnership's units are its shares
		if pattern.search(name):
			return kind
	if etf or _ETF.search(name):
		return "etf"
	if re.search(r"\b(common|ordinary|ord|capital)\s+(stock|shares?)\b|\bshares\b|\bL\.?P\.?\b|\bunits\b", name, re.I):
		return "stock"
	return ""


EXCHANGES = {"A": "AMEX", "N": "NYSE", "P": "ARCA", "Z": "BATS", "V": "IEX", "Q": "NASDAQ"}   # otherlisted's codes


def parse_listing(text: str, symbol_column: str) -> dict[str, tuple[str, str, str]]:
	"""One of the directory's files -> symbol -> (security name, exchange, kind). Test issues and the trailer line
	left out. The exchange: otherlisted's column (AMEX, NYSE, ARCA, BATS, IEX), else NASDAQ."""
	lines = text.splitlines()
	if not lines:
		return {}
	head = lines[0].split("|")
	try:
		at, named, etf = head.index(symbol_column), head.index("Security Name"), head.index("ETF")
	except ValueError:
		return {}
	test = head.index("Test Issue") if "Test Issue" in head else -1
	where = head.index("Exchange") if "Exchange" in head else -1
	out: dict[str, tuple[str, str, str]] = {}
	for line in lines[1:]:
		cells = line.split("|")
		if len(cells) < len(head) or line.startswith("File Creation Time"):
			continue
		if test >= 0 and cells[test] == "Y":
			continue
		symbol = cells[at].strip()
		if symbol:
			name = cells[named].strip()
			exchange = EXCHANGES.get(cells[where].strip(), "") if where >= 0 else "NASDAQ"
			out[symbol] = (name, exchange, from_name(name, cells[etf] == "Y") or "stock")
	return out


def parse(text: str, symbol_column: str) -> dict[str, str]:
	"""One of the directory's files -> symbol -> kind. Test issues and the trailer line left out."""
	return {symbol: kind for symbol, (_name, _exchange, kind) in parse_listing(text, symbol_column).items()}


async def listing(get: Callable[[str], Awaitable[str]], log: logging.Logger | None = None
		) -> dict[str, tuple[str, str, str]]:
	"""Nasdaq Trader's directory, both files: symbol -> (name, exchange, kind); a file that cannot be read is left
	out (logged), so {} when neither could be."""
	log = log or logging.getLogger("brackfast_gateway.kinds")
	out: dict[str, tuple[str, str, str]] = {}
	for url, column in zip(URLS, ("Symbol", "ACT Symbol")):
		try:
			out.update(parse_listing(await get(url), column))
		except Exception as exc:
			log.warning("symbol directory: %s not read: %s", url, exc)
	return out


async def directory(get: Callable[[str], Awaitable[str]], log: logging.Logger | None = None) -> dict[str, str]:
	"""Nasdaq Trader's directory, both files (``get``: url -> its text): symbol -> kind; {} when neither could be
	read (logged)."""
	log = log or logging.getLogger("brackfast_gateway.kinds")
	out: dict[str, str] = {}
	for url, column in zip(URLS, ("Symbol", "ACT Symbol")):
		try:
			out.update(parse(await get(url), column))
		except Exception as exc:
			log.warning("asset kinds: %s not read: %s", url, exc)
	return out


async def http_text(url: str) -> str:
	import aiohttp
	async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=TIMEOUT)) as session:
		async with session.get(url) as response:
			response.raise_for_status()
			return await response.text()
