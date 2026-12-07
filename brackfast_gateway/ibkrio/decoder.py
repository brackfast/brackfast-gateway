"""Incoming gateway messages -> ``models.ib`` structs.

Layouts for server versions MIN_CLIENT_VERSION..MAX_CLIENT_VERSION (157..178),
the same as the official API's EDecoder and ib_async. Messages ibkrio does not
use decode to None.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable

from .models.ib import (
	AccountDownloadEnd, AccountSummaryEnd, AccountSummaryValue, AccountUpdateTime, AccountValue,
	CommissionReport, CompletedOrder, CompletedOrdersEnd, Contract, ContractData, ContractDataEnd,
	ContractDetails, CurrentTime, ErrorMsg, Execution, ExecutionEnd, HeadTimestamp, HistoricalBar,
	HistoricalData, HistoricalDataUpdate, HistoricalNews, HistoricalNewsEnd, HistoricalTick, HistoricalTickBidAsk,
	HistoricalTickLast, HistoricalTicks, IBOrder, ManagedAccounts, MarketDataType, NewsProvider, NewsProviders,
	NextValidId, OpenOrder, OpenOrderEnd,
	OrderBound, OrderState, OrderStatusMsg, PnL, PortfolioValue, PositionEnd, PositionMsg, RealTimeBar,
	ScannerData, ScannerParameters, ScanRow, SymbolSample, SymbolSamples, TickByTickBidAsk, TickByTickLast, TickByTickMidPoint, TickGeneric,
	TickPrice, TickReqParams, TickSize, TickSnapshotEnd, TickString,
)
from .protocol import UNSET_DOUBLE, Fields, In, parse_datetime

log = logging.getLogger("ibkrio.decoder")

# order condition type -> number of fields after the type
_CONDITION_FIELDS = {1: 6, 3: 3, 4: 3, 5: 4, 6: 5, 7: 5}


def _dec(f: Fields) -> Decimal:
	return f.decimal() or Decimal(0)


def _contract11(f: Fields) -> Contract:
	"""conId .. tradingClass without primaryExchange (open / completed orders, executions)."""
	return Contract(
		con_id=f.int(), symbol=f.str(), sec_type=f.str(), last_trade_date=f.str(), strike=f.float(),
		right=f.str(), multiplier=f.str(), exchange=f.str(), currency=f.str(), local_symbol=f.str(),
		trading_class=f.str(),
	)


class Decoder:
	def __init__(self, server_version: int = 0):
		self.server_version = server_version
		self._handlers: dict[int, Callable[[Fields], Any]] = {
			In.TICK_PRICE: self._tick_price,
			In.TICK_SIZE: self._tick_size,
			In.ORDER_STATUS: self._order_status,
			In.ERR_MSG: self._error,
			In.OPEN_ORDER: self._open_order,
			In.ACCT_VALUE: self._account_value,
			In.PORTFOLIO_VALUE: self._portfolio_value,
			In.ACCT_UPDATE_TIME: lambda f: (f.skip(), AccountUpdateTime(f.str()))[1],
			In.NEXT_VALID_ID: lambda f: (f.skip(), NextValidId(f.int()))[1],
			In.CONTRACT_DATA: self._contract_data,
			In.EXECUTION_DATA: self._execution,
			In.MANAGED_ACCTS: lambda f: (f.skip(), ManagedAccounts([a for a in f.str().split(",") if a]))[1],
			In.HISTORICAL_DATA: self._historical_data,
			In.TICK_GENERIC: lambda f: (f.skip(), TickGeneric(f.int(), f.int(), f.float()))[1],
			In.TICK_STRING: lambda f: (f.skip(), TickString(f.int(), f.int(), f.str()))[1],
			In.CURRENT_TIME: lambda f: (f.skip(), CurrentTime(datetime.fromtimestamp(f.int(), timezone.utc)))[1],
			In.REAL_TIME_BARS: self._real_time_bar,
			In.CONTRACT_DATA_END: lambda f: (f.skip(), ContractDataEnd(f.int()))[1],
			In.OPEN_ORDER_END: lambda f: OpenOrderEnd(),
			In.ACCT_DOWNLOAD_END: lambda f: (f.skip(), AccountDownloadEnd(f.str()))[1],
			In.EXECUTION_DATA_END: lambda f: (f.skip(), ExecutionEnd(f.int()))[1],
			In.TICK_SNAPSHOT_END: lambda f: (f.skip(), TickSnapshotEnd(f.int()))[1],
			In.MARKET_DATA_TYPE: lambda f: (f.skip(), MarketDataType(f.int(), f.int()))[1],
			In.COMMISSION_REPORT: self._commission_report,
			In.POSITION_DATA: self._position,
			In.POSITION_END: lambda f: PositionEnd(),
			In.ACCOUNT_SUMMARY: lambda f: (f.skip(), AccountSummaryValue(f.int(), f.str(), f.str(), f.str(), f.str()))[1],
			In.ACCOUNT_SUMMARY_END: lambda f: (f.skip(), AccountSummaryEnd(f.int()))[1],
			In.SYMBOL_SAMPLES: self._symbol_samples,
			In.SCANNER_PARAMETERS: lambda f: (f.skip(), ScannerParameters(f.str()))[1],
			In.SCANNER_DATA: self._scanner_data,
			In.TICK_REQ_PARAMS: lambda f: TickReqParams(f.int(), f.float(), f.str(), f.int()),
			In.HEAD_TIMESTAMP: lambda f: HeadTimestamp(f.int(), f.str()),
			In.PNL: lambda f: PnL(f.int(), f.opt_float(), f.opt_float(), f.opt_float()),
			In.NEWS_PROVIDERS: self._news_providers,
			In.HISTORICAL_NEWS: lambda f: HistoricalNews(f.int(), f.str(), f.str(), f.str(), f.str()),
			In.HISTORICAL_NEWS_END: lambda f: HistoricalNewsEnd(f.int(), f.str() == "1"),
			In.HISTORICAL_DATA_UPDATE: self._historical_data_update,
			In.HISTORICAL_TICKS: self._historical_ticks,
			In.HISTORICAL_TICKS_BID_ASK: self._historical_ticks_bid_ask,
			In.HISTORICAL_TICKS_LAST: self._historical_ticks_last,
			In.TICK_BY_TICK: self._tick_by_tick,
			In.ORDER_BOUND: lambda f: OrderBound(f.int(), f.int(), f.int()),
			In.COMPLETED_ORDER: self._completed_order,
			In.COMPLETED_ORDERS_END: lambda f: CompletedOrdersEnd(),
		}

	def decode(self, fields: list[str]) -> Any:
		"""One message's fields -> struct (None for unknown / unused messages)."""
		msg_id = int(fields[0])
		handler = self._handlers.get(msg_id)
		if handler is None:
			return None
		return handler(Fields(fields[1:]))

	# -- ticks -----------------------------------------------------------------

	def _tick_price(self, f: Fields) -> TickPrice:
		f.skip()  # version
		return TickPrice(f.int(), f.int(), f.float(), f.decimal(), f.int())

	def _tick_size(self, f: Fields) -> TickSize:
		f.skip()
		return TickSize(f.int(), f.int(), f.decimal())

	def _tick_by_tick(self, f: Fields) -> Any:
		req_id, tick_type, time = f.int(), f.int(), f.int()
		if tick_type in (1, 2):
			return TickByTickLast(req_id, tick_type, time, f.float(), _dec(f), f.int(), f.str(), f.str())
		if tick_type == 3:
			return TickByTickBidAsk(req_id, time, f.float(), f.float(), _dec(f), _dec(f), f.int())
		if tick_type == 4:
			return TickByTickMidPoint(req_id, time, f.float())
		return None

	# -- errors ------------------------------------------------------------------

	def _error(self, f: Fields) -> ErrorMsg:
		f.skip()
		req_id, code, message = f.int(), f.int(), f.str()
		advanced = f.str() if self.server_version >= 166 else ""
		return ErrorMsg(req_id, code, message, advanced)

	# -- contracts -------------------------------------------------------------------

	def _contract_data(self, f: Fields) -> ContractData:
		if self.server_version < 164:
			f.skip()  # version
		req_id = f.int()
		c = Contract(symbol=f.str(), sec_type=f.str())
		last_times = f.str()
		c.strike = f.float()
		c.right, c.exchange, c.currency, c.local_symbol = f.str(), f.str(), f.str(), f.str()
		d = ContractDetails(contract=c, market_name=f.str())
		c.trading_class = f.str()
		c.con_id = f.int()
		d.min_tick = f.float()
		if self.server_version < 164:
			f.skip()  # mdSizeMultiplier
		c.multiplier = f.str()
		d.order_types, d.valid_exchanges = f.str(), f.str()
		d.price_magnifier, d.under_con_id = f.int(), f.int()
		d.long_name = f.str()
		c.primary_exchange = f.str()
		d.contract_month, d.industry, d.category, d.subcategory = f.str(), f.str(), f.str(), f.str()
		d.time_zone_id, d.trading_hours, d.liquid_hours = f.str(), f.str(), f.str()
		d.ev_rule, d.ev_multiplier = f.str(), f.float()
		for _ in range(f.int()):
			tag = f.str()
			d.sec_ids[tag] = f.str()
		d.agg_group = f.int()
		d.under_symbol, d.under_sec_type, d.market_rule_ids = f.str(), f.str(), f.str()
		d.real_expiration_date, d.stock_type = f.str(), f.str()
		if self.server_version == 163:
			d.suggested_size_increment = f.decimal()
		if self.server_version >= 164:
			d.min_size, d.size_increment, d.suggested_size_increment = f.decimal(), f.decimal(), f.decimal()
		times = last_times.split("-" if "-" in last_times else None)
		if times:
			c.last_trade_date = times[0]
		return ContractData(req_id, d)

	def _news_providers(self, f: Fields) -> NewsProviders:
		return NewsProviders([NewsProvider(f.str(), f.str()) for _ in range(f.int())])

	def _scanner_data(self, f: Fields) -> ScannerData:
		f.skip()  # version
		req_id = f.int()
		rows = []
		for _ in range(f.int()):
			rank = f.int()
			c = Contract(con_id=f.int(), symbol=f.str(), sec_type=f.str(), last_trade_date=f.str(), strike=f.float(),
				right=f.str(), exchange=f.str(), currency=f.str(), local_symbol=f.str())
			f.skip()  # marketName
			c.trading_class = f.str()
			distance, benchmark, projection = f.str(), f.str(), f.str()
			f.skip()  # legsStr
			rows.append(ScanRow(rank, c, distance, benchmark, projection))
		return ScannerData(req_id, rows)

	def _symbol_samples(self, f: Fields) -> SymbolSamples:
		req_id = f.int()
		samples = []
		for _ in range(f.int()):
			c = Contract(con_id=f.int(), symbol=f.str(), sec_type=f.str(), primary_exchange=f.str(), currency=f.str())
			derivative = [f.str() for _ in range(f.int())]
			description = ""
			if self.server_version >= 176:
				description = f.str()
				f.skip()  # issuerId
			samples.append(SymbolSample(c, derivative, description))
		return SymbolSamples(req_id, samples)

	# -- orders --------------------------------------------------------------------

	def _order_status(self, f: Fields) -> OrderStatusMsg:
		return OrderStatusMsg(
			order_id=f.int(), status=f.str(), filled=_dec(f), remaining=_dec(f), avg_fill_price=f.float(),
			perm_id=f.int(), parent_id=f.int(), last_fill_price=f.float(), client_id=f.int(),
			why_held=f.str(), mkt_cap_price=f.float(),
		)

	@staticmethod
	def _skip_combo_scale_hedge(f: Fields) -> None:
		"""comboLegsDescrip .. hedgeParam (the same in open and completed orders)."""
		f.skip()  # comboLegsDescrip
		f.skip(8 * f.int())  # combo legs
		f.skip(f.int())  # order combo legs (price)
		f.skip(2 * f.int())  # smart combo routing params
		f.skip(2)  # scaleInitLevelSize, scaleSubsLevelSize
		increment = f.float(UNSET_DOUBLE)
		if 0 < increment < UNSET_DOUBLE:
			f.skip(7)
		if f.str():  # hedgeType
			f.skip()  # hedgeParam

	@staticmethod
	def _skip_algo(f: Fields) -> None:
		if f.str():  # algoStrategy
			f.skip(2 * f.int())

	@staticmethod
	def _skip_conditions(f: Fields) -> None:
		n = f.int()
		for _ in range(n):
			f.skip(_CONDITION_FIELDS[f.int()])
		if n:
			f.skip(2)  # conditionsIgnoreRth, conditionsCancelOrder

	def _open_order(self, f: Fields) -> OpenOrder:
		o = IBOrder(order_id=f.int())
		c = _contract11(f)
		o.action, o.total_quantity, o.order_type = f.str(), _dec(f), f.str()
		o.lmt_price, o.aux_price = f.decimal(), f.decimal()
		o.tif, o.oca_group, o.account = f.str(), f.str(), f.str()
		f.skip(2)  # openClose, origin
		o.order_ref = f.str()
		o.client_id, o.perm_id = f.int(), f.int()
		o.outside_rth = f.bool()
		f.skip(2)  # hidden, discretionaryAmt
		o.good_after_time = f.str()
		f.skip(4)  # sharesAllocation, faGroup, faMethod, faPercentage
		if self.server_version < 177:
			f.skip()  # faProfile
		f.skip()  # modelCode
		o.good_till_date = f.str()
		# rule80A .. stockRangeUpper, displaySize, blockOrder, sweepToFill, allOrNone, minQty
		f.skip(17)
		o.oca_type = f.int()
		f.skip(3)  # eTradeOnly, firmQuoteOnly, nbboPriceCap
		o.parent_id = f.int()
		f.skip(3)  # triggerMethod, volatility, volatilityType
		if f.str():  # deltaNeutralOrderType
			f.skip(9)  # deltaNeutralAuxPrice + 8
		else:
			f.skip()  # deltaNeutralAuxPrice
		f.skip(2)  # continuousUpdate, referencePriceType
		o.trail_stop_price, o.trailing_percent = f.decimal(), f.decimal()
		f.skip(2)  # basisPoints, basisPointsType
		self._skip_combo_scale_hedge(f)
		f.skip(4)  # optOutSmartRouting, clearingAccount, clearingIntent, notHeld
		if f.bool():  # delta neutral contract
			f.skip(3)
		self._skip_algo(f)
		f.skip()  # solicited
		o.what_if = f.bool()
		st = OrderState(status=f.str())
		(st.init_margin_before, st.maint_margin_before, st.equity_with_loan_before, st.init_margin_change,
			st.maint_margin_change, st.equity_with_loan_change, st.init_margin_after, st.maint_margin_after,
			st.equity_with_loan_after) = (f.str() for _ in range(9))
		st.commission, st.min_commission, st.max_commission = f.opt_float(), f.opt_float(), f.opt_float()
		st.commission_currency, st.warning_text = f.str(), f.str()
		f.skip(2)  # randomizeSize, randomizePrice
		if o.order_type in ("PEG BENCH", "PEGBENCH"):
			f.skip(5)
		self._skip_conditions(f)
		f.skip(2)  # adjustedOrderType, triggerPrice
		trail = f.decimal()
		if trail is not None:
			o.trail_stop_price = trail
		f.skip(8)  # lmtPriceOffset .. adjustableTrailingUnit, soft dollar tier (3)
		o.cash_qty = f.decimal()
		return OpenOrder(c, o, st)

	def _completed_order(self, f: Fields) -> CompletedOrder:
		o = IBOrder()
		c = _contract11(f)
		o.action, o.total_quantity, o.order_type = f.str(), _dec(f), f.str()
		o.lmt_price, o.aux_price = f.decimal(), f.decimal()
		o.tif, o.oca_group, o.account = f.str(), f.str(), f.str()
		f.skip(2)  # openClose, origin
		o.order_ref = f.str()
		o.perm_id = f.int()
		o.outside_rth = f.bool()
		f.skip(2)  # hidden, discretionaryAmt
		o.good_after_time = f.str()
		f.skip(3)  # faGroup, faMethod, faPercentage
		if self.server_version < 177:
			f.skip()
		f.skip()  # modelCode
		o.good_till_date = f.str()
		# rule80A .. exemptCode (6), startingPrice .. stockRangeUpper (5), displaySize, sweepToFill, allOrNone, minQty
		f.skip(15)
		o.oca_type = f.int()
		f.skip(3)  # triggerMethod, volatility, volatilityType
		if f.str():  # deltaNeutralOrderType
			f.skip(5)
		else:
			f.skip()
		f.skip(2)  # continuousUpdate, referencePriceType
		o.trail_stop_price, o.trailing_percent = f.decimal(), f.decimal()
		self._skip_combo_scale_hedge(f)
		f.skip(3)  # clearingAccount, clearingIntent, notHeld
		if f.bool():
			f.skip(3)
		self._skip_algo(f)
		f.skip()  # solicited
		st = OrderState(status=f.str())
		f.skip(2)  # randomizeSize, randomizePrice
		if o.order_type in ("PEG BENCH", "PEGBENCH"):
			f.skip(5)
		self._skip_conditions(f)
		trail = f.decimal()
		if trail is not None:
			o.trail_stop_price = trail
		f.skip()  # lmtPriceOffset
		o.cash_qty = f.decimal()
		f.skip(3)  # dontUseAutoPriceForHedge, isOmsContainer, autoCancelDate
		o.filled_quantity = f.decimal()
		f.skip(5)  # refFuturesConId, autoCancelParent, shareholder, imbalanceOnly, routeMarketableToBbo
		o.parent_perm_id = f.int()
		st.completed_time, st.completed_status = f.str(), f.str()
		return CompletedOrder(c, o, st)

	def _execution(self, f: Fields) -> Execution:
		req_id, order_id = f.int(), f.int()
		c = _contract11(f)
		exec_id, time_str = f.str(), f.str()
		return Execution(
			req_id=req_id, contract=c, exec_id=exec_id, time=parse_datetime(time_str), account=f.str(),
			exchange=f.str(), side=f.str(), shares=_dec(f), price=f.float(), perm_id=f.int(),
			client_id=f.int(), order_id=order_id, liquidation=f.int(), cum_qty=_dec(f), avg_price=f.float(),
			order_ref=f.str(), model_code=(f.skip(2), f.str())[1], last_liquidity=f.int(),
		)

	def _commission_report(self, f: Fields) -> CommissionReport:
		f.skip()
		return CommissionReport(f.str(), f.float(), f.str(), f.opt_float())

	# -- account / positions ---------------------------------------------------------

	def _position(self, f: Fields) -> PositionMsg:
		f.skip()
		account = f.str()
		c = Contract(
			con_id=f.int(), symbol=f.str(), sec_type=f.str(), last_trade_date=f.str(), strike=f.float(),
			right=f.str(), multiplier=f.str(), exchange=f.str(), currency=f.str(), local_symbol=f.str(),
			trading_class=f.str(),
		)
		return PositionMsg(account, c, _dec(f), f.float())

	def _account_value(self, f: Fields) -> AccountValue:
		f.skip()
		return AccountValue(f.str(), f.str(), f.str(), f.str())

	def _portfolio_value(self, f: Fields) -> PortfolioValue:
		f.skip()
		c = Contract(
			con_id=f.int(), symbol=f.str(), sec_type=f.str(), last_trade_date=f.str(), strike=f.float(),
			right=f.str(), multiplier=f.str(), primary_exchange=f.str(), currency=f.str(),
			local_symbol=f.str(), trading_class=f.str(),
		)
		return PortfolioValue(c, _dec(f), f.float(), f.float(), f.float(), f.opt_float(), f.opt_float(), f.str())

	# -- historical data -------------------------------------------------------------

	@staticmethod
	def _bar(f: Fields) -> HistoricalBar:
		return HistoricalBar(f.str(), f.float(), f.float(), f.float(), f.float(), _dec(f), f.float(), f.int())

	def _historical_data(self, f: Fields) -> HistoricalData:
		req_id, start, end = f.int(), f.str(), f.str()
		return HistoricalData(req_id, start, end, [self._bar(f) for _ in range(f.int())])

	def _historical_data_update(self, f: Fields) -> HistoricalDataUpdate:
		req_id, count, day = f.int(), f.int(), f.str()
		o, c, h, l, wap, volume = f.float(), f.float(), f.float(), f.float(), f.float(), _dec(f)
		return HistoricalDataUpdate(req_id, HistoricalBar(day, o, h, l, c, volume, wap, count))

	def _real_time_bar(self, f: Fields) -> RealTimeBar:
		f.skip()
		return RealTimeBar(f.int(), f.int(), f.float(), f.float(), f.float(), f.float(), _dec(f), f.float(), f.int())

	def _historical_ticks(self, f: Fields) -> HistoricalTicks:
		req_id = f.int()
		ticks = []
		for _ in range(f.int()):
			time = f.int()
			f.skip()
			ticks.append(HistoricalTick(time, f.float(), _dec(f)))
		return HistoricalTicks(req_id, ticks, f.bool())

	def _historical_ticks_bid_ask(self, f: Fields) -> HistoricalTicks:
		req_id = f.int()
		ticks = [HistoricalTickBidAsk(f.int(), f.int(), f.float(), f.float(), _dec(f), _dec(f)) for _ in range(f.int())]
		return HistoricalTicks(req_id, ticks, f.bool())

	def _historical_ticks_last(self, f: Fields) -> HistoricalTicks:
		req_id = f.int()
		ticks = [HistoricalTickLast(f.int(), f.int(), f.float(), _dec(f), f.str(), f.str()) for _ in range(f.int())]
		return HistoricalTicks(req_id, ticks, f.bool())
