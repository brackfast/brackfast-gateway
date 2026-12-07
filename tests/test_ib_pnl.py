"""IB's day P/L (2026-12-02): IB paper sends no PreviousDayEquityWithLoanValue, so ibkrio's get_account takes
last_equity = equity - reqPnL's daily P&L; the first answer alone (IB paper: 0.0) waits for the next one or
PNL_SETTLE. No gateway."""
import asyncio
import sys
from decimal import Decimal

import pytest

from brackfast_gateway.ibkrio.decoder import Decoder
from brackfast_gateway.ibkrio.models.ib import AccountSummaryValue, PnL
from brackfast_gateway.ibkrio.protocol import UNSET_DOUBLE, In, Out
from brackfast_gateway.ibkrio.trading import TradingClient


def test_decoding_pnl():
	d = Decoder(178)
	assert d.decode([str(In.PNL), "9", "12.6204", "0.0", "12.62055805"]) == PnL(9, 12.6204, 0.0, 12.62055805)
	assert d.decode([str(In.PNL), "9", "-3.5", "", str(UNSET_DOUBLE)]) == PnL(9, -3.5, None, None)


class FakeClient:
	"""An IBClient for get_account: the summary from ``values``; reqPnL recorded, its answers fed by the test."""

	def __init__(self, values: dict[str, str]):
		self.values = values
		self.account = "DU123456"
		self.is_ready = True
		self.timeout = 5.0
		self.sent: list[tuple] = []
		self.subs: dict = {}
		self._req = 100

	def add_listener(self, listener):
		pass

	def next_req_id(self):
		self._req += 1
		return self._req

	def subscribe(self, req_id, callback, on_error=None):
		self.subs[req_id] = callback

	def unsubscribe(self, req_id):
		self.subs.pop(req_id, None)

	def send(self, *fields):
		self.sent.append(fields)

	async def collect(self, send, item=(), end=(), **kw):
		send(1)
		return [AccountSummaryValue(1, self.account, k, v, "USD") for k, v in self.values.items()]

	def pnl(self, daily: float):
		for req, callback in self.subs.items():
			callback(PnL(req, daily, 0.0, daily))


def test_last_equity_from_the_daily_pnl(monkeypatch):
	async def run():
		client = FakeClient({"NetLiquidation": "85270.42", "TotalCashValue": "85418.96"})
		trading = TradingClient(client, None, None)
		monkeypatch.setattr(sys.modules["brackfast_gateway.ibkrio.trading"], "PNL_SETTLE", 0.05)   # ibkrio.trading by name: the models'
		acc = await trading.get_account()
		assert acc.last_equity is None                                 # asked now, no answer yet
		assert [f for f in client.sent if f[0] == Out.REQ_PNL] == [(Out.REQ_PNL, 101, "DU123456", "")]
		client.pnl(0.0)                                                 # IB paper's first answer: not yet
		assert (await trading.get_account()).last_equity is None
		client.pnl(12.62)                                               # the second: settled
		acc = await trading.get_account()
		assert acc.last_equity == Decimal("85270.42") - Decimal("12.62")
		assert [f for f in client.sent if f[0] == Out.REQ_PNL] == [(Out.REQ_PNL, 101, "DU123456", "")]   # once
		# a first answer alone counts after PNL_SETTLE
		trading2 = TradingClient(FakeClient({"NetLiquidation": "1000"}), None, None)
		await trading2.get_account()
		trading2._client.pnl(0.0)                                       # a first 0.0: after PNL_SETTLE
		assert trading2.daily_pnl() is None
		await asyncio.sleep(0.06)
		assert trading2.daily_pnl() == 0.0
		trading3 = TradingClient(FakeClient({"NetLiquidation": "1000"}), None, None)
		await trading3.get_account()
		trading3._client.pnl(-5.0)                                      # any other first answer: at once
		assert trading3.daily_pnl() == -5.0

	asyncio.run(run())


def test_previous_day_equity_wins_and_a_disconnect_asks_again():
	async def run():
		client = FakeClient({"NetLiquidation": "1000", "PreviousDayEquityWithLoanValue": "990"})
		trading = TradingClient(client, None, None)
		await trading.get_account()
		client.pnl(3.0)
		client.pnl(4.0)
		assert (await trading.get_account()).last_equity == Decimal("990")   # IB's own value where it sends one
		trading._on_message(type("StreamDisconnected", (), {})())
		assert not client.subs                                              # dropped with the connection
		assert trading.daily_pnl() is None                                  # asks again, no answer yet
		assert [f[1] for f in client.sent if f[0] == Out.REQ_PNL] == [101, 102]

	asyncio.run(run())


def test_wait_daily_pnl():
	async def run():
		client = FakeClient({"NetLiquidation": "1000"})
		trading = TradingClient(client, None, None)
		loop = asyncio.get_running_loop()
		loop.call_later(0.15, client.pnl, 0.0)
		loop.call_later(0.3, client.pnl, 7.5)
		assert await trading.wait_daily_pnl(2.0) == 7.5             # subscribed by the wait, settled by the second
		assert await TradingClient(FakeClient({}), None, None).wait_daily_pnl(0.2) is None   # no answer: None

	asyncio.run(run())


if __name__ == "__main__":
	pytest.main([__file__, "-q"])
