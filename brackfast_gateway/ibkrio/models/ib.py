"""IB's own structures (contracts, orders, executions) and the decoded gateway messages.

These are what the gateway sends; the alpacio-style models in ``trading`` /
``market`` / ``stream`` are built from them. Field names are IB's in snake case.
Unset prices are None.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import msgspec


class Contract(msgspec.Struct, kw_only=True):
	con_id: int = 0
	symbol: str = ""
	sec_type: str = ""                 # STK, OPT, FUT, CASH, CRYPTO, IND, ...
	last_trade_date: str = ""          # lastTradeDateOrContractMonth
	strike: float = 0.0
	right: str = ""
	multiplier: str = ""
	exchange: str = ""
	primary_exchange: str = ""
	currency: str = ""
	local_symbol: str = ""
	trading_class: str = ""
	sec_id_type: str = ""
	sec_id: str = ""
	include_expired: bool = False

	@classmethod
	def stock(cls, symbol: str, exchange: str = "SMART", currency: str = "USD", primary_exchange: str = "") -> Contract:
		return cls(symbol=symbol, sec_type="STK", exchange=exchange, currency=currency, primary_exchange=primary_exchange)

	@classmethod
	def crypto(cls, symbol: str, currency: str = "USD", exchange: str = "PAXOS") -> Contract:
		return cls(symbol=symbol, sec_type="CRYPTO", exchange=exchange, currency=currency)

	def wire(self) -> tuple:
		"""The 12 fields most requests send for a contract."""
		strike = self.strike if self.strike else 0.0
		return (self.con_id, self.symbol, self.sec_type, self.last_trade_date, strike, self.right,
			self.multiplier, self.exchange, self.primary_exchange, self.currency, self.local_symbol,
			self.trading_class)


class ContractDetails(msgspec.Struct, kw_only=True):
	contract: Contract
	market_name: str = ""
	min_tick: float = 0.0
	order_types: str = ""
	valid_exchanges: str = ""
	price_magnifier: int = 0
	under_con_id: int = 0
	long_name: str = ""
	contract_month: str = ""
	industry: str = ""
	category: str = ""
	subcategory: str = ""
	time_zone_id: str = ""
	trading_hours: str = ""            # "20261022:0400-20261022:2000;20261024:CLOSED;..."
	liquid_hours: str = ""             # regular hours, same format
	ev_rule: str = ""
	ev_multiplier: float = 0.0
	sec_ids: dict[str, str] = msgspec.field(default_factory=dict)
	agg_group: int = 0
	under_symbol: str = ""
	under_sec_type: str = ""
	market_rule_ids: str = ""
	real_expiration_date: str = ""
	stock_type: str = ""
	min_size: Decimal | None = None
	size_increment: Decimal | None = None
	suggested_size_increment: Decimal | None = None


class IBOrder(msgspec.Struct, kw_only=True):
	"""The order fields ibkrio reads and writes; placeOrder sends IB's defaults for the rest."""
	order_id: int = 0
	client_id: int = 0
	perm_id: int = 0
	parent_id: int = 0
	action: str = ""                   # BUY / SELL / SSHORT
	total_quantity: Decimal = Decimal(0)
	order_type: str = ""               # MKT, LMT, STP, STP LMT, TRAIL, TRAIL LIMIT, MOC, LOC, ...
	lmt_price: Decimal | None = None
	aux_price: Decimal | None = None   # stop price; trailing amount for TRAIL
	tif: str = "DAY"                   # DAY, GTC, OPG, IOC, FOK, GTD, DTC
	oca_group: str = ""
	oca_type: int = 0
	account: str = ""
	order_ref: str = ""                # client order id
	transmit: bool = True
	outside_rth: bool = False
	good_after_time: str = ""
	good_till_date: str = ""
	trail_stop_price: Decimal | None = None
	trailing_percent: Decimal | None = None
	what_if: bool = False
	cash_qty: Decimal | None = None
	filled_quantity: Decimal | None = None   # completed orders
	parent_perm_id: int = 0                  # completed orders


class OrderState(msgspec.Struct, kw_only=True):
	status: str = ""
	init_margin_before: str = ""
	maint_margin_before: str = ""
	equity_with_loan_before: str = ""
	init_margin_change: str = ""
	maint_margin_change: str = ""
	equity_with_loan_change: str = ""
	init_margin_after: str = ""
	maint_margin_after: str = ""
	equity_with_loan_after: str = ""
	commission: float | None = None
	min_commission: float | None = None
	max_commission: float | None = None
	commission_currency: str = ""
	warning_text: str = ""
	completed_time: str = ""
	completed_status: str = ""


# -- decoded messages -------------------------------------------------------------

class ErrorMsg(msgspec.Struct):
	req_id: int
	code: int
	message: str
	advanced: str = ""


class NextValidId(msgspec.Struct):
	order_id: int


class ManagedAccounts(msgspec.Struct):
	accounts: list[str]


class CurrentTime(msgspec.Struct):
	time: datetime


class OpenOrder(msgspec.Struct):
	contract: Contract
	order: IBOrder
	state: OrderState


class OpenOrderEnd(msgspec.Struct):
	pass


class CompletedOrder(msgspec.Struct):
	contract: Contract
	order: IBOrder
	state: OrderState


class CompletedOrdersEnd(msgspec.Struct):
	pass


class OrderStatusMsg(msgspec.Struct):
	order_id: int
	status: str
	filled: Decimal
	remaining: Decimal
	avg_fill_price: float
	perm_id: int
	parent_id: int
	last_fill_price: float
	client_id: int
	why_held: str
	mkt_cap_price: float


class Execution(msgspec.Struct, kw_only=True):
	req_id: int
	contract: Contract
	exec_id: str
	time: datetime
	account: str
	exchange: str
	side: str                          # BOT / SLD
	shares: Decimal
	price: float
	perm_id: int
	client_id: int
	order_id: int
	liquidation: int
	cum_qty: Decimal
	avg_price: float
	order_ref: str
	model_code: str = ""
	last_liquidity: int = 0


class ExecutionEnd(msgspec.Struct):
	req_id: int


class CommissionReport(msgspec.Struct):
	exec_id: str
	commission: float
	currency: str
	realized_pnl: float | None


class PositionMsg(msgspec.Struct):
	account: str
	contract: Contract
	position: Decimal
	avg_cost: float


class PositionEnd(msgspec.Struct):
	pass


class AccountSummaryValue(msgspec.Struct):
	req_id: int
	account: str
	tag: str
	value: str
	currency: str


class AccountSummaryEnd(msgspec.Struct):
	req_id: int


class PortfolioValue(msgspec.Struct):
	contract: Contract
	position: Decimal
	market_price: float
	market_value: float
	average_cost: float
	unrealized_pnl: float | None
	realized_pnl: float | None
	account: str


class AccountValue(msgspec.Struct):
	key: str
	value: str
	currency: str
	account: str


class AccountUpdateTime(msgspec.Struct):
	time: str


class AccountDownloadEnd(msgspec.Struct):
	account: str


class ContractData(msgspec.Struct):
	req_id: int
	details: ContractDetails


class ContractDataEnd(msgspec.Struct):
	req_id: int


class SymbolSample(msgspec.Struct):
	contract: Contract
	derivative_sec_types: list[str]
	description: str = ""


class ScanRow(msgspec.Struct):
	"""One instrument of a scanner's list: its rank (0 best) and contract."""
	rank: int
	contract: Contract
	distance: str = ""
	benchmark: str = ""
	projection: str = ""


class ScannerData(msgspec.Struct):
	req_id: int
	rows: list[ScanRow]


class ScannerParameters(msgspec.Struct):
	xml: str


class SymbolSamples(msgspec.Struct):
	req_id: int
	samples: list[SymbolSample]


class HistoricalBar(msgspec.Struct):
	date: str                          # epoch seconds (formatDate=2) or "YYYYMMDD" for daily bars
	open: float
	high: float
	low: float
	close: float
	volume: Decimal
	wap: float
	count: int


class HistoricalData(msgspec.Struct):
	req_id: int
	start: str
	end: str
	bars: list[HistoricalBar]


class HistoricalDataUpdate(msgspec.Struct):
	req_id: int
	bar: HistoricalBar


class NewsProvider(msgspec.Struct):
	code: str                          # "BRFG", "DJNL", ...
	name: str


class NewsProviders(msgspec.Struct):
	providers: list[NewsProvider]      # the ones this account may ask (reqNewsProviders: no request id)


class HistoricalNews(msgspec.Struct):
	req_id: int
	time: str                          # "2026-11-27 14:08:42.0" (UTC)
	provider_code: str
	article_id: str
	headline: str                      # may start with "{A:800015:L:en:K:n/a:C:0.97}" (metadata)


class HistoricalNewsEnd(msgspec.Struct):
	req_id: int
	has_more: bool


class PnL(msgspec.Struct):
	"""reqPnL: the account's profit / loss, sent again as it changes (about every second); None where IB sends none."""
	req_id: int
	daily: float | None                # today's (since the previous close)
	unrealized: float | None
	realized: float | None


class HeadTimestamp(msgspec.Struct):
	req_id: int
	timestamp: str


class RealTimeBar(msgspec.Struct):
	req_id: int
	time: int
	open: float
	high: float
	low: float
	close: float
	volume: Decimal
	wap: float
	count: int


class TickPrice(msgspec.Struct):
	req_id: int
	tick_type: int
	price: float
	size: Decimal | None
	attrib: int


class TickSize(msgspec.Struct):
	req_id: int
	tick_type: int
	size: Decimal | None


class TickString(msgspec.Struct):
	req_id: int
	tick_type: int
	value: str


class TickGeneric(msgspec.Struct):
	req_id: int
	tick_type: int
	value: float


class TickReqParams(msgspec.Struct):
	req_id: int
	min_tick: float
	bbo_exchange: str
	snapshot_permissions: int


class TickSnapshotEnd(msgspec.Struct):
	req_id: int


class MarketDataType(msgspec.Struct):
	req_id: int
	market_data_type: int


class TickByTickLast(msgspec.Struct):
	req_id: int
	tick_type: int                     # 1 Last, 2 AllLast
	time: int
	price: float
	size: Decimal
	mask: int                          # 1 past limit, 2 unreported
	exchange: str
	special_conditions: str


class TickByTickBidAsk(msgspec.Struct):
	req_id: int
	time: int
	bid_price: float
	ask_price: float
	bid_size: Decimal
	ask_size: Decimal
	mask: int


class TickByTickMidPoint(msgspec.Struct):
	req_id: int
	time: int
	mid_point: float


class HistoricalTick(msgspec.Struct):
	time: int
	price: float
	size: Decimal


class HistoricalTickLast(msgspec.Struct):
	time: int
	mask: int
	price: float
	size: Decimal
	exchange: str
	special_conditions: str


class HistoricalTickBidAsk(msgspec.Struct):
	time: int
	mask: int
	bid_price: float
	ask_price: float
	bid_size: Decimal
	ask_size: Decimal


class HistoricalTicks(msgspec.Struct):
	req_id: int
	ticks: list
	done: bool


class OrderBound(msgspec.Struct):
	perm_id: int
	client_id: int
	order_id: int
