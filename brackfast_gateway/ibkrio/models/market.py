"""Market data models, the same as alpacio's (TradeData, QuoteData, BarData, BarsParams, ...).

Timestamps are aware UTC datetimes. Bars are labelled by their start; daily
bars by New York midnight of their day (as Alpaca does).
"""
from __future__ import annotations

from datetime import datetime

import msgspec

from .base import Model, Request


class TradeData(Model, kw_only=True):
	timestamp: datetime = msgspec.field(name="t")
	price: float = msgspec.field(name="p")
	size: float = msgspec.field(name="s")
	id: int | None = msgspec.field(default=None, name="i")
	exchange: str | None = msgspec.field(default=None, name="x")
	conditions: list[str] = msgspec.field(default_factory=list, name="c")
	tape: str | None = msgspec.field(default=None, name="z")
	taker_side: str | None = msgspec.field(default=None, name="tks")


class QuoteData(Model, kw_only=True):
	timestamp: datetime = msgspec.field(name="t")
	bid_price: float = msgspec.field(name="bp")
	bid_size: float = msgspec.field(name="bs")
	ask_price: float = msgspec.field(name="ap")
	ask_size: float = msgspec.field(name="as")
	bid_exchange: str | None = msgspec.field(default=None, name="bx")
	ask_exchange: str | None = msgspec.field(default=None, name="ax")
	conditions: list[str] = msgspec.field(default_factory=list, name="c")
	tape: str | None = msgspec.field(default=None, name="z")

	@property
	def mid(self) -> float:
		return (self.bid_price + self.ask_price) * 0.5

	@property
	def spread(self) -> float:
		return self.ask_price - self.bid_price


class BarData(Model, kw_only=True):
	timestamp: datetime = msgspec.field(name="t")
	open: float = msgspec.field(name="o")
	high: float = msgspec.field(name="h")
	low: float = msgspec.field(name="l")
	close: float = msgspec.field(name="c")
	volume: float = msgspec.field(name="v")
	trade_count: int | None = msgspec.field(default=None, name="n")
	vwap: float | None = msgspec.field(default=None, name="vw")


class Snapshot(Model, kw_only=True):
	latest_trade: TradeData | None = None
	latest_quote: QuoteData | None = None
	minute_bar: BarData | None = None
	daily_bar: BarData | None = None
	prev_daily_bar: BarData | None = None
	delayed: bool = False                   # (ibkrio) the numbers are IB's delayed ones


# -- request params ------------------------------------------------------------

class NewsArticle(Model, kw_only=True):
	"""A headline, as alpacio's news article (IB: no summary, no url; ``source`` the provider's code, "DJ-N")."""
	id: str                                  # IB's article id ("DJ-N$1fe8e136")
	headline: str
	created_at: datetime                     # UTC
	symbols: list[str] = msgspec.field(default_factory=list)
	source: str = ""
	summary: str = ""
	url: str = ""


class _HistoricalParams(Request, kw_only=True, omit_defaults=False):
	symbols: list[str]
	start: datetime | None = None        # use tz-aware datetimes
	end: datetime | None = None          # None = now
	limit: int | None = None             # alpacio: page size; ibkrio: at most this many per symbol (newest kept)
	sort: str | None = None              # "asc" (default) | "desc"
	feed: str | None = None              # alpacio only, ignored
	asof: str | None = None              # alpacio only, ignored
	currency: str | None = None          # alpacio only, ignored
	rth: bool = False                    # ibkrio: regular trading hours only (IB useRTH)


class BarsParams(_HistoricalParams, kw_only=True, omit_defaults=False):
	timeframe: str                       # "1Min", "5Min", "15Min", "1Hour", "1Day", "1Week", "1Month", ... (also "5Sec")
	adjustment: str | None = "split"     # "raw" / "split": IB TRADES (split adjusted); "dividend" / "all": ADJUSTED_LAST


class TradesParams(_HistoricalParams, kw_only=True, omit_defaults=False):
	pass


class QuotesParams(_HistoricalParams, kw_only=True, omit_defaults=False):
	pass
