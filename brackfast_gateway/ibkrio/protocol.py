"""TWS API socket protocol: framing, field encoding / decoding, message ids, IB date formats.

Every message is a 4-byte big-endian length followed by fields, each terminated
by a NUL byte. The handshake is ``b"API\\0"`` + a framed ``"v<min>..<max>"``; the
server answers with its version and connection time, then the client sends
START_API. Server versions above ``MAX_CLIENT_VERSION`` switch messages to
protobuf, so the range stays at the text protocol (the same range ib_async uses).
"""
from __future__ import annotations

import math
import re
import struct
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

MIN_CLIENT_VERSION = 157
MAX_CLIENT_VERSION = 178

UNSET_INTEGER = 2 ** 31 - 1
UNSET_DOUBLE = 1.7976931348623157e308

ET = ZoneInfo("America/New_York")
_HUGE = Decimal("1e300")         # IB sends unset decimals as 1.7976931348623157E308


class Out:
	"""Outgoing message ids."""
	REQ_MKT_DATA = 1
	CANCEL_MKT_DATA = 2
	PLACE_ORDER = 3
	CANCEL_ORDER = 4
	REQ_OPEN_ORDERS = 5
	REQ_ACCT_DATA = 6
	REQ_EXECUTIONS = 7
	REQ_IDS = 8
	REQ_CONTRACT_DATA = 9
	REQ_AUTO_OPEN_ORDERS = 15
	REQ_ALL_OPEN_ORDERS = 16
	REQ_MANAGED_ACCTS = 17
	REQ_HISTORICAL_DATA = 20
	REQ_SCANNER_SUBSCRIPTION = 22
	CANCEL_SCANNER_SUBSCRIPTION = 23
	REQ_SCANNER_PARAMETERS = 24
	CANCEL_HISTORICAL_DATA = 25
	REQ_CURRENT_TIME = 49
	REQ_REAL_TIME_BARS = 50
	CANCEL_REAL_TIME_BARS = 51
	REQ_GLOBAL_CANCEL = 58
	REQ_MARKET_DATA_TYPE = 59
	REQ_POSITIONS = 61
	REQ_ACCOUNT_SUMMARY = 62
	CANCEL_ACCOUNT_SUMMARY = 63
	CANCEL_POSITIONS = 64
	START_API = 71
	REQ_MATCHING_SYMBOLS = 81
	REQ_NEWS_PROVIDERS = 85
	REQ_HISTORICAL_NEWS = 86
	REQ_HEAD_TIMESTAMP = 87
	CANCEL_HEAD_TIMESTAMP = 90
	REQ_PNL = 92
	CANCEL_PNL = 93
	REQ_HISTORICAL_TICKS = 96
	REQ_TICK_BY_TICK_DATA = 97
	CANCEL_TICK_BY_TICK_DATA = 98
	REQ_COMPLETED_ORDERS = 99


class In:
	"""Incoming message ids."""
	TICK_PRICE = 1
	TICK_SIZE = 2
	ORDER_STATUS = 3
	ERR_MSG = 4
	OPEN_ORDER = 5
	ACCT_VALUE = 6
	PORTFOLIO_VALUE = 7
	ACCT_UPDATE_TIME = 8
	NEXT_VALID_ID = 9
	CONTRACT_DATA = 10
	EXECUTION_DATA = 11
	MANAGED_ACCTS = 15
	HISTORICAL_DATA = 17
	SCANNER_PARAMETERS = 19
	SCANNER_DATA = 20
	TICK_GENERIC = 45
	TICK_STRING = 46
	CURRENT_TIME = 49
	REAL_TIME_BARS = 50
	CONTRACT_DATA_END = 52
	OPEN_ORDER_END = 53
	ACCT_DOWNLOAD_END = 54
	EXECUTION_DATA_END = 55
	TICK_SNAPSHOT_END = 57
	MARKET_DATA_TYPE = 58
	COMMISSION_REPORT = 59
	POSITION_DATA = 61
	POSITION_END = 62
	ACCOUNT_SUMMARY = 63
	ACCOUNT_SUMMARY_END = 64
	TICK_REQ_PARAMS = 81
	SYMBOL_SAMPLES = 79
	NEWS_PROVIDERS = 85
	HISTORICAL_NEWS = 86
	HISTORICAL_NEWS_END = 87
	HEAD_TIMESTAMP = 88
	HISTORICAL_DATA_UPDATE = 90
	HISTORICAL_TICKS = 96
	PNL = 94
	HISTORICAL_TICKS_BID_ASK = 97
	HISTORICAL_TICKS_LAST = 98
	TICK_BY_TICK = 99
	ORDER_BOUND = 100
	COMPLETED_ORDER = 101
	COMPLETED_ORDERS_END = 102


# -- framing -------------------------------------------------------------------

def frame(payload: bytes) -> bytes:
	return struct.pack(">I", len(payload)) + payload


def handshake(connect_options: str = "") -> bytes:
	versions = f"v{MIN_CLIENT_VERSION}..{MAX_CLIENT_VERSION}"
	if connect_options:
		versions += " " + connect_options
	return b"API\0" + frame(versions.encode())


def _field(value: Any) -> str:
	if value is None:
		return ""
	if isinstance(value, bool):  # before int: bool is an int
		return "1" if value else "0"
	if isinstance(value, int):
		return "" if value == UNSET_INTEGER else str(value)
	if isinstance(value, float):
		if value == UNSET_DOUBLE:
			return ""
		if value == math.inf:
			return "Infinite"
		return repr(value)
	if isinstance(value, Decimal):
		return format(value.normalize(), "f")
	return str(value)


def encode(fields: Iterable[Any]) -> bytes:
	"""One framed message. None / UNSET become empty fields, bools 1 / 0."""
	return frame("".join(_field(f) + "\0" for f in fields).encode())


class Fields:
	"""Sequential reader over the fields of one incoming message."""

	__slots__ = ("_f", "_i")

	def __init__(self, fields: list[str]):
		self._f = fields
		self._i = 0

	def __len__(self) -> int:
		return len(self._f) - self._i

	def str(self) -> str:
		i = self._i
		self._i = i + 1
		return self._f[i] if i < len(self._f) else ""

	def int(self, default: int = 0) -> int:
		s = self.str()
		return int(s) if s else default

	def float(self, default: float = 0.0) -> float:
		s = self.str()
		if not s:
			return default
		if s == "Infinite":
			return math.inf
		return float(s)

	def opt_float(self) -> float | None:
		"""None when empty or IB's unset value."""
		s = self.str()
		if not s:
			return None
		v = float(s)
		return None if v == UNSET_DOUBLE else v

	def opt_int(self) -> int | None:
		s = self.str()
		if not s:
			return None
		v = int(s)
		return None if v == UNSET_INTEGER else v

	def decimal(self) -> Decimal | None:
		s = self.str()
		if not s or s == "Infinite":
			return None
		d = Decimal(s)
		return None if abs(d) >= _HUGE else d

	def bool(self) -> bool:
		s = self.str()
		return bool(int(s)) if s else False

	def skip(self, n: int = 1) -> None:
		self._i += n

	def rest(self) -> list[str]:
		out = self._f[self._i:]
		self._i = len(self._f)
		return out


# -- dates and times -----------------------------------------------------------

_local_tz = datetime.now().astimezone().tzinfo


def _zone(name: str):
	try:
		return ZoneInfo(name)
	except (ZoneInfoNotFoundError, ValueError):
		return None


_DT = re.compile(r"^(\d{8})[ -]+(\d{1,2}):(\d{2}):?(\d{2})?(?:\s+(.+))?$")


def parse_datetime(text: str, tz=None) -> datetime | date | None:
	"""IB date / time strings -> aware UTC datetime (or a date for "YYYYMMDD").

	Formats: epoch seconds, "YYYYMMDD", "YYYYMMDD-HH:MM:SS" (UTC),
	"YYYYMMDD HH:MM:SS" (``tz``, else the local zone: the gateway runs on this
	machine) and "YYYYMMDD HH:MM:SS Zone/Name".
	"""
	text = text.strip()
	if not text:
		return None
	if text.isdigit():
		if len(text) == 8:
			return date(int(text[:4]), int(text[4:6]), int(text[6:]))
		return datetime.fromtimestamp(int(text), timezone.utc)
	m = _DT.match(text)
	if m is None:
		raise ValueError(f"unknown IB date format: {text!r}")
	day, hh, mm, ss, zone = m.groups()
	naive = datetime(int(day[:4]), int(day[4:6]), int(day[6:]), int(hh), int(mm), int(ss or 0))
	if "-" in text[8:9] and zone is None:
		info = timezone.utc
	else:
		info = (_zone(zone) if zone else None) or tz or _local_tz
	return naive.replace(tzinfo=info).astimezone(timezone.utc)


def format_datetime(value: datetime | None) -> str:
	"""Aware datetime -> "YYYYMMDD-HH:MM:SS" (UTC), None -> "" (= now)."""
	if value is None:
		return ""
	if value.tzinfo is None:
		raise ValueError("use timezone-aware datetimes")
	return value.astimezone(timezone.utc).strftime("%Y%m%d-%H:%M:%S")


def et_midnight(day: date) -> datetime:
	"""New York midnight of ``day`` in UTC (how Alpaca stamps daily bars)."""
	return datetime(day.year, day.month, day.day, tzinfo=ET).astimezone(timezone.utc)


def duration(span: timedelta) -> str:
	"""Smallest IB duration string covering ``span`` ("S" up to a day, "D" up to a year, else "Y")."""
	secs = max(1, math.ceil(span.total_seconds()))
	if secs <= 86400:
		return f"{secs} S"
	days = math.ceil(secs / 86400)
	if days <= 365:
		return f"{days} D"
	return f"{math.ceil(days / 365)} Y"
