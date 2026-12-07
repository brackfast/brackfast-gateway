"""Stream messages, the same names and fields as alpacio's.

``StreamConnected`` / ``StreamReady`` / ``StreamDisconnected`` are lifecycle
events of the gateway connection, dispatched through the same handlers.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import msgspec

from .base import Model
from .market import BarData, QuoteData, TradeData
from .trading import Order


# -- lifecycle events ------------------------------------------------------------

class StreamConnected(Model, kw_only=True):
	url: str


class StreamReady(Model, kw_only=True):
	"""Connected and subscribed."""
	url: str


class StreamDisconnected(Model, kw_only=True):
	url: str


# -- market data -------------------------------------------------------------------

class Trade(TradeData, kw_only=True):
	"""Tick-by-tick trade (IB "AllLast"); ``conditions`` are IB's special conditions."""
	symbol: str = msgspec.field(name="S")


class Quote(QuoteData, kw_only=True):
	"""Top of book from IB's market data line (bid / ask price or size changed)."""
	symbol: str = msgspec.field(name="S")


class Bar(BarData, kw_only=True):
	"""Minute bar, sent once complete (when the next minute's first update arrives)."""
	symbol: str = msgspec.field(name="S")


class DailyBar(BarData, kw_only=True):
	symbol: str = msgspec.field(name="S")


class UpdatedBar(BarData, kw_only=True):
	"""Correction of the last minute bar (as alpacio; IB sends none so far)."""
	symbol: str = msgspec.field(name="S")


class FormingBar(BarData, kw_only=True):
	"""ibkrio only: the forming minute bar, updated by IB about every 5 s."""
	symbol: str = msgspec.field(name="S")


class Error(Model, kw_only=True):
	"""An IB error for a stream subscription (e.g. 354: no market data permission)."""
	code: int
	msg: str
	symbol: str | None = None


# message type -> subscription channel
CHANNELS: dict[type, str] = {
	Trade: "trades",
	Quote: "quotes",
	Bar: "bars",
	FormingBar: "bars",
}


# -- order updates ---------------------------------------------------------------------

class TradeUpdate(Model, kw_only=True):
	"""Order lifecycle event (see TradeEvent)."""
	event: str
	order: Order
	timestamp: datetime | None = None
	execution_id: str | None = None
	price: Decimal | None = None             # fill / partial_fill
	qty: Decimal | None = None               # fill / partial_fill
	position_qty: Decimal | None = None      # fill / partial_fill (when the position is known)

	@property
	def symbol(self) -> str:
		return self.order.symbol
