"""The gateway protocol: msgpack messages over a websocket. See PROTOCOL.md.

Every message is a msgpack map with a ``msg`` key naming its kind. Times are msgpack
timestamps (extension -1), always UTC. Prices and quantities are floats. The protocol does
not depend on the broker: the same messages work for any broker a gateway connects to.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

import msgspec

BARS_MANY = 200                         # GetBarsMany's symbols at most
PROTOCOL_VERSION = 3                    # 2: SubmitBracket's stop_price (stop / stop limit entries); 3: SubmitOco
NEWS_MAX = 500                          # GetNews.limit at most
PORT = 4102                             # the default port, paper and live alike


class Message(msgspec.Struct, kw_only=True, tag_field="msg", omit_defaults=True):
	"""Base of all protocol messages."""


# == client -> gateway ==============================================================

class Hello(Message, tag="hello"):
	"""First message of every connection. The gateway closes the connection if it does not
	come within 5 s or if ``protocol`` is not supported."""
	protocol: int
	client: str                         # a name for logs and the gateway's client list


class SubmitBracket(Message, tag="submit_bracket"):
	"""Entry with a take profit and a stop loss. The legs get the ids ``<id>.tp`` and ``<id>.sl``.

	The entry: market (neither price), limit (``limit_price``), stop (``stop_price``) or stop limit (both)."""
	id: str                             # chosen by the client, unique, at most 48 characters
	symbol: str
	side: str                           # "buy" | "sell" (of the entry)
	qty: float                          # whole shares
	take_profit: float                  # limit price of the take profit leg
	stop_loss: float                    # stop price of the stop loss leg
	limit_price: float | None = None    # the entry's limit price
	stop_price: float | None = None     # the entry's stop price (a breakout entry)
	stop_loss_limit: float | None = None    # stop limit instead of stop for the stop loss leg
	tif: str = "gtc"                    # "day" | "gtc"


class SubmitOco(Message, tag="submit_oco"):
	"""Exits of an open position: a take profit and a stop loss, one cancels the other (OCO). The take
	profit gets ``id`` (role take_profit), the stop loss ``<id>.sl`` (role stop_loss, parent_id ``id``).
	Cancelling either cancels both."""
	id: str
	symbol: str
	side: str                           # "buy" | "sell" of the exits: "sell" for a long position
	qty: float                          # whole shares
	take_profit: float                  # limit price of the take profit
	stop_loss: float                    # stop price of the stop loss
	stop_loss_limit: float | None = None    # stop limit instead of stop for the stop loss
	tif: str = "gtc"                    # "day" | "gtc"


class SubmitOrder(Message, tag="submit_order"):
	"""A single order."""
	id: str
	symbol: str
	side: str
	qty: float
	type: str                           # "market" | "limit" | "stop" | "stop_limit"
	limit_price: float | None = None
	stop_price: float | None = None
	tif: str = "day"
	extended_hours: bool = False        # also outside 9:30 - 16:00: the broker's types and tifs (EXTENDED_HOURS)


class ReplaceOrder(Message, tag="replace_order"):
	"""New prices / qty of a working order; the order keeps its id. None: unchanged."""
	id: str
	limit_price: float | None = None
	stop_price: float | None = None
	qty: float | None = None


class CancelOrder(Message, tag="cancel_order"):
	"""Cancelling an entry cancels its legs."""
	id: str


class CancelAll(Message, tag="cancel_all"):
	symbol: str = ""                    # "": every working order of the account


class ClosePosition(Message, tag="close_position"):
	"""Cancel the symbol's working orders, then close its position at market."""
	symbol: str


class FlattenAll(Message, tag="flatten_all"):
	"""Cancel all orders and close all positions."""


class GetBars(Message, tag="get_bars"):
	"""Historical bars, answered with ``Bars`` (same ``request_id``)."""
	request_id: int
	symbol: str
	timeframe: str                      # "1m" "5m" "15m" "30m" "1h" "1D" "1W" "1M"
	start: datetime | None = None
	end: datetime | None = None         # None: now
	limit: int = 1000                   # the newest ``limit`` bars up to ``end``


class GetBarsMany(Message, tag="get_bars_many"):
	"""Many symbols' historical bars in one request (2026-12-02: a whole market's daily bars took 13,000 GetBars,
	four minutes), answered with ``BarsMany`` (same ``request_id``). Only when ``Welcome.features`` has
	"bars_many". ``symbols``: ``BARS_MANY`` at most (more: refused); every bar from ``start`` to ``end``."""
	request_id: int
	symbols: list[str]
	timeframe: str                      # as GetBars'
	start: datetime
	end: datetime | None = None         # None: now


class GetAssets(Message, tag="get_assets"):
	"""The symbols the data source has (US stocks and ETFs that trade), answered with ``Assets``. Only when the
	gateway's ``Welcome.features`` has "assets" (older gateways do not know this message)."""
	request_id: int


class SearchSymbols(Message, tag="search_symbols"):
	"""The symbols matching what is typed (the start of a symbol, or a word of the name), best first, answered with
	``Symbols``: a symbol box's list. Only when ``Welcome.features`` has "symbol_search". A source that limits
	searches (IB: about one a second) answers the newest of the queries sent meanwhile; the others get no answer."""
	request_id: int
	query: str
	limit: int = 10


class GetSnapshots(Message, tag="get_snapshots"):
	"""Many symbols' numbers of the day at once (last, previous close, the day's open / high / low / volume),
	answered with ``Snapshots``. ``symbols`` empty: the whole market, when ``Welcome.features`` has
	"market_snapshot"; else when it has "snapshots". A data source without a live snapshot
	answers with the last trading day's end-of-day numbers (``Snapshots.delay``)."""
	request_id: int
	symbols: list[str] = msgspec.field(default_factory=list)


class GetScan(Message, tag="get_scan"):
	"""A market scan of the broker's own servers (IB's market scanner): ``code`` the scan (IB's scan codes,
	"TOP_PERC_GAIN", "HOT_BY_VOLUME", ...), ``filters`` IB's filter tags and their values ("priceAbove",
	"priceBelow", "volumeAbove", "marketCapAbove1e6", "marketCapBelow1e6"), answered with ``Scan``: the US stocks it
	found, best first (``rows`` at most, IB sends 50 at most). Only when ``Welcome.features`` has "scanner"."""
	request_id: int
	code: str
	filters: dict[str, float] = msgspec.field(default_factory=dict)
	rows: int = 50


class GetNews(Message, tag="get_news"):
	"""The newest news about ``symbols`` (empty: the whole market's) (``limit`` at most, NEWS_MAX, newest first),
	from ``start`` on (None: the newest whatever their age), answered with ``News``. Only when ``Welcome.features`` has "news" (Alpaca as the
	data source)."""
	request_id: int
	symbols: list[str]                  # required, so that [] is sent too (a default is left out on the wire, and the
	limit: int = 50                     # first gateway with news, 0.5.2.dev9, could not read a request without it)
	start: datetime | None = None
	end: datetime | None = None         # up to then (None: now); only where ``Welcome.features`` has "news_range"
	                                    # (2026-12-07, Brackfast Brunch: a past day's stories; a gateway without it
	                                    # ignores the field and answers the newest)


class GetEarnings(Message, tag="get_earnings"):
	"""The companies' earnings reports (forms 8-K with item 2.02 at SEC EDGAR) of ``symbols`` (empty: every symbol
	known), answered with ``Earnings``. Only when ``Welcome.features`` has "earnings"."""
	request_id: int
	symbols: list[str]                  # required, so that [] is sent too


class Subscribe(Message, tag="subscribe"):
	"""Live data for symbols: ``Quote`` and / or ``Bar`` (1m, forming and complete)."""
	symbols: list[str]
	quotes: bool = True
	bars: bool = True


class Unsubscribe(Message, tag="unsubscribe"):
	symbols: list[str]


# == gateway -> client ==============================================================

class Welcome(Message, tag="welcome"):
	"""Answer to Hello. Then the current state follows: Status, Account, every Position,
	every working Order (and the orders that finished today)."""
	protocol: int
	gateway: str                        # name and version, e.g. "brackfastgw 0.1.0"
	broker: str                         # "alpaca" | "ibkr" | "simulated"
	environment: str                    # "paper" | "live"
	account: str                        # account number
	# what this gateway can answer beyond the first protocol 3 (older gateways send none; older clients ignore it):
	# "assets" (GetAssets), "snapshots" (GetSnapshots with symbols), "market_snapshot" (GetSnapshots without),
	# "symbol_search" (SearchSymbols), "news" (GetNews), "news_range" (GetNews.end), "bars_many" (GetBarsMany), "earnings" (GetEarnings),
	# "scanner" (GetScan), "iex_volume" (the volumes are one exchange's only, IEX: Alpaca's free plan, a few percent
	# of the market's; a screener's volume thresholds should be lower)
	features: list[str] = msgspec.field(default_factory=list)


class Status(Message, tag="status"):
	state: str                          # "starting" | "ready" | "error" | "stopping"
	trading_connected: bool = False     # order updates from the broker
	market_data_connected: bool = False
	clients: list[str] = msgspec.field(default_factory=list)
	text: str = ""


class Account(Message, tag="account"):
	account: str
	currency: str = "USD"
	equity: float = 0.0
	last_equity: float = 0.0            # equity at the previous close
	cash: float = 0.0
	buying_power: float = 0.0
	daytrade_count: int = 0
	pattern_day_trader: bool = False
	ts: datetime | None = None


class Position(Message, tag="position"):
	"""qty > 0 long, < 0 short, 0: the position is closed (sent once)."""
	symbol: str
	qty: float
	avg_price: float = 0.0
	current_price: float = 0.0
	market_value: float = 0.0
	unrealized_pl: float = 0.0


class Order(Message, tag="order"):
	"""The state of an order after every change.

	Status: "pending" (not acknowledged yet) | "open" | "held" (a bracket leg waiting for its
	entry) | "partially_filled" | "filled" | "canceled" | "expired" | "rejected". The last four
	are final. Role: "simple" | "entry" | "take_profit" | "stop_loss". Orders placed elsewhere
	(the broker's web site, other apps) are reported too, with origin "external".
	"""
	id: str
	symbol: str
	side: str
	type: str
	qty: float
	status: str
	role: str = "simple"
	parent_id: str = ""                 # legs: the entry's id
	leg_ids: list[str] = msgspec.field(default_factory=list)
	limit_price: float | None = None
	stop_price: float | None = None
	tif: str = "day"
	filled_qty: float = 0.0
	avg_fill_price: float | None = None
	origin: str = ""                    # client name, or "external"
	reason: str = ""                    # why rejected / why a replace failed
	broker_id: str = ""
	created_at: datetime | None = None
	updated_at: datetime | None = None
	extended_hours: bool = False        # may trade outside 9:30 - 16:00 New York (IB: outside RTH)


FINAL = frozenset({"filled", "canceled", "expired", "rejected"})

# Which orders may trade in the extended hours (``SubmitOrder.extended_hours``), per broker (``Welcome.broker``):
# (order types, tifs). Alpaca: limit orders with day only. IB (paper test 2026-12-08, IB Gateway): limit and stop
# limit, day and gtc; a stop is placed with "Outside Regular Trading Hours is ignored" (2109), a market order has
# no extended hours either. Another broker (the simulated one): Alpaca's rule.
EXTENDED_HOURS: dict[str, tuple[frozenset[str], frozenset[str]]] = {
	"alpaca": (frozenset({"limit"}), frozenset({"day"})),
	"ibkr": (frozenset({"limit", "stop_limit"}), frozenset({"day", "gtc"})),
}
_TYPE_WORDS = {"limit": "limit", "stop_limit": "stop limit", "stop": "stop", "market": "market"}


def extended_hours_problem(broker: str, order_type: str, tif: str) -> str:
	"""Why an order of ``order_type`` and ``tif`` cannot trade in the extended hours at ``broker``; "" when it can."""
	types, tifs = EXTENDED_HOURS.get(broker, EXTENDED_HOURS["alpaca"])
	if order_type not in types:
		return "extended hours: " + " and ".join(_TYPE_WORDS.get(t, t) for t in sorted(types)) + " orders only"
	if tif not in tifs:
		return "extended hours: tif " + " or ".join(sorted(tifs)) + " only"
	return ""


class Fill(Message, tag="fill"):
	order_id: str
	symbol: str
	side: str
	qty: float                          # this fill
	price: float
	ts: datetime
	role: str = "simple"


class Reply(Message, tag="reply"):
	"""Result of a command: ``id`` is the order id (or symbol) it was about."""
	command: str                        # the command's msg, e.g. "submit_bracket"
	id: str
	ok: bool
	text: str = ""


class BarData(msgspec.Struct, array_like=True, gc=False):
	"""One bar as an array [ts, open, high, low, close, volume]; ts = start of the bar."""
	ts: datetime
	open: float
	high: float
	low: float
	close: float
	volume: float


class Bars(Message, tag="bars"):
	"""Answer to GetBars, oldest first."""
	request_id: int
	symbol: str
	timeframe: str
	bars: list[BarData]
	text: str = ""                      # error text when the request failed (bars empty)
	name: str = ""                      # the instrument's name, e.g. "Apple Inc. Common Stock"; "" unknown (optional:
	                                    # older gateways leave it out, older clients ignore it)


class BarsMany(Message, tag="bars_many"):
	"""Answer to GetBarsMany: by symbol, oldest first. A symbol without bars in that time is left out; ``text``:
	why the request failed (``bars`` empty)."""
	request_id: int
	timeframe: str
	bars: dict[str, list[BarData]]
	text: str = ""


class AssetData(msgspec.Struct, array_like=True, gc=False):
	"""One asset as an array [symbol, name, exchange, short, kind, sector, industry]. ``short``: whether it can be sold short, "easy" (easy
	to borrow), "hard" (shortable, hard to borrow), "no", "" not known (the source does not say; optional: an older
	gateway's array has three elements, an older client ignores the fourth). ``kind``: what security it is, one of
	ASSET_KINDS, "" not known (optional as ``short``: an older gateway sends four elements). ``sector``: one of
	ASSET_SECTORS, ``industry``: the SEC's title of the company's SIC code ("Semiconductors & Related Devices"); ""
	not known (optional: an older gateway sends five elements; feature "sectors")."""
	symbol: str
	name: str = ""
	exchange: str = ""
	short: str = ""
	kind: str = ""
	sector: str = ""
	industry: str = ""


# AssetData.kind: common / ordinary shares (a REIT's, an MLP's too), exchange-traded fund, exchange-traded note,
# depositary shares of a foreign company, preferred shares, closed-end fund, listed debt, a SPAC's unit, warrant, right
ASSET_KINDS = ("stock", "etf", "etn", "adr", "preferred", "fund", "note", "unit", "warrant", "right")

# AssetData.sector: groups of SEC SIC codes, the gateway's own grouping (gateway/sectors.py); "blank_check": SPACs;
# "other": a code in none of the groups
ASSET_SECTORS = ("technology", "health", "financial", "real_estate", "energy", "materials", "industrial",
	"consumer_discretionary", "consumer_staples", "communication", "utilities", "blank_check", "other")


class Assets(Message, tag="assets"):
	"""Answer to GetAssets, by symbol."""
	request_id: int
	assets: list[AssetData]
	text: str = ""                      # error text when the request failed (assets empty)


class Symbols(Message, tag="symbols"):
	"""Answer to SearchSymbols: the matches, best first (``short`` not known: "")."""
	request_id: int
	query: str
	assets: list[AssetData]
	text: str = ""                      # error text when the search failed (assets empty)


class SnapshotData(msgspec.Struct, array_like=True, gc=False):
	"""One symbol's day as an array [symbol, ts, last, prev_close, open, high, low, volume, close, prev_volume,
	premarket_volume, close_time]; ts:
	the time of
	``last`` (a trade, or the day bar's start for end-of-day numbers). 0.0: not known. ``close``: outside the regular
	session, its last close (the 16:00 one, a half day's earlier) that the extended hours' change is measured
	against (pre-market: the previous session's, after hours: today's); 0.0 during the session, or where the source
	does not know it (an older gateway's array has no ninth element). ``prev_volume``: the previous trading day's
	volume (the day ``prev_close`` closed), 0.0 where not known (older gateways: no tenth element).
	``premarket_volume``: shares traded 4:00 - 9:30 New York on the latest trading day whose pre-market has begun
	(during it: so far; after the open: fixed); 0.0 where not known (Alpaca for given symbols only, not the whole
	market; older gateways)."""
	symbol: str
	ts: datetime
	last: float
	prev_close: float
	open: float
	high: float
	low: float
	volume: float
	close: float = 0.0
	prev_volume: float = 0.0
	premarket_volume: float = 0.0
	close_time: datetime | None = None       # when ``close`` was made: the session's end (a half day's 13:00); None: not
	                                         # known (no close, a source without a calendar, older gateways)


class Snapshots(Message, tag="snapshots"):
	"""Answer to GetSnapshots, by symbol; symbols the source does not know are left out."""
	request_id: int
	snapshots: list[SnapshotData]
	delay: str = ""                     # how old the numbers are: "realtime" | "delayed" (15 min) | "end_of_day"
	text: str = ""                      # error text when the request failed (snapshots empty)


class Scan(Message, tag="scan"):
	"""Answer to GetScan: the symbols the scan found, best first."""
	request_id: int
	code: str
	symbols: list[str]
	text: str = ""                      # error text when the scan failed (symbols empty)


class NewsItem(msgspec.Struct, kw_only=True, omit_defaults=True):
	"""One story: ``time`` when it was published (UTC), the symbols it is about, ``summary`` (may be empty), ``url``
	its page at the source."""
	id: str
	time: datetime
	headline: str
	source: str = ""
	symbols: list[str] = msgspec.field(default_factory=list)
	summary: str = ""
	url: str = ""


class News(Message, tag="news"):
	"""Answer to GetNews: the stories, newest first."""
	request_id: int
	items: list[NewsItem] = msgspec.field(default_factory=list)
	text: str = ""                      # error text when the request failed (items empty)


class Earnings(Message, tag="earnings"):
	"""Answer to GetEarnings: per symbol its company's earnings reports of the last ten years, oldest first, each
	when the SEC accepted it in New York's time, "2026-11-02 16:30", or the date alone where the time is not known
	("2019-04-12"); a symbol whose company has not been read yet (or that the SEC does not list) is left out, one
	read without reports has []. The first time the gateway reads them in the background over some minutes: a
	later request has more."""
	request_id: int
	earnings: dict[str, list[str]] = msgspec.field(default_factory=dict)
	text: str = ""                      # error text when the request failed


class Bar(Message, tag="bar"):
	"""Live 1m bar: forming (complete False, sent again as it changes) or complete."""
	symbol: str
	ts: datetime
	open: float
	high: float
	low: float
	close: float
	volume: float
	complete: bool = False


class Quote(Message, tag="quote"):
	symbol: str
	ts: datetime
	bid: float
	bid_size: float
	ask: float
	ask_size: float


class Event(Message, tag="event"):
	"""Log line for the client's user: commands, broker events, errors."""
	ts: datetime
	level: str                          # "info" | "warning" | "error"
	text: str
	client: str = ""


ClientMessage = (
	Hello | SubmitBracket | SubmitOco | SubmitOrder | ReplaceOrder | CancelOrder | CancelAll | ClosePosition
	| FlattenAll | GetBars | GetBarsMany | GetAssets | SearchSymbols | GetSnapshots | GetScan | GetNews | GetEarnings | Subscribe | Unsubscribe
)
GatewayMessage = (
	Welcome | Status | Account | Position | Order | Fill | Reply | Bars | BarsMany | Assets | Symbols | Snapshots | Scan | News | Earnings | Bar | Quote | Event
)

_encoder = msgspec.msgpack.Encoder()
_client_decoder = msgspec.msgpack.Decoder(ClientMessage)
_gateway_decoder = msgspec.msgpack.Decoder(GatewayMessage)


def encode(msg: Message) -> bytes:
	return _encoder.encode(msg)


def decode_client(data: bytes) -> Any:
	return _client_decoder.decode(data)


def decode_gateway(data: bytes) -> Any:
	return _gateway_decoder.decode(data)
