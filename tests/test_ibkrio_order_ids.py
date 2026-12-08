"""ibkrio placing an order again with new ids when IB calls its order id a duplicate (103): IB's nextValidId can be
too low (after a bracket of an earlier connection of the same client id that day). No rejection reported then."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest

from brackfast_gateway.ibkrio.errors import IBKRError
from brackfast_gateway.ibkrio.models import OrderRequest, StopLoss, TakeProfit
from brackfast_gateway.ibkrio.models.ib import Contract, ErrorMsg
from brackfast_gateway.ibkrio.orders import OrderTracker
from brackfast_gateway.ibkrio.trading import DUPLICATE_TRIES, TradingClient


class FakeIB:
	"""The client side TradingClient uses; ``answer(order_ids)`` decides IB's answer to each placed order."""

	def __init__(self, tracker, answer):
		self.client_id, self.account, self.server_version, self.timeout = 78, "DU1", 178, 2.0
		self._next = 8                              # IB's nextValidId: 8, though 8 and 9 were used
		self.tracker, self.answer, self.placed = tracker, answer, []

	async def connect(self):
		pass

	def add_listener(self, listener):
		pass

	def next_order_id(self):
		self._next += 1
		return self._next - 1

	def skip_order_ids(self, n):
		self._next += n

	def send(self, *fields):
		order_id = fields[1] if isinstance(fields[1], int) else fields[2]
		self.placed.append(order_id)
		asyncio.get_running_loop().call_soon(self.answer, self, order_id)


def tracked(tracker, order_id):
	return tracker._by_ref.get((78, order_id))


def refuse_8_and_9(ib, order_id):
	"""IB: 8 and 9 used before (103); a leg of a refused parent: 135; others taken."""
	t = tracked(ib.tracker, order_id)
	if order_id in (8, 9):
		ib.tracker._on_error(ErrorMsg(order_id, 103, "Duplicate order id"))
	elif t is not None and t.ib.parent_id in (8, 9):
		ib.tracker._on_error(ErrorMsg(order_id, 135, f"Can't find order with id = {t.ib.parent_id}"))
	elif t is not None:
		ib.tracker._ack(t)


def bracket():
	return OrderRequest.limit("SPY", "buy", 1, Decimal("360"), client_order_id="b1", order_class="bracket",
		take_profit=TakeProfit(limit_price=Decimal("396")), stop_loss=StopLoss(stop_price=Decimal("324")))


async def client_with(answer):
	tracker = OrderTracker(78)
	updates = []
	tracker._listeners.append(updates.append)
	ib = FakeIB(tracker, answer)
	contracts = SimpleNamespace(contract=lambda symbol: asyncio.sleep(0, Contract(con_id=1, symbol=symbol, sec_type="STK")))
	return TradingClient(ib, contracts, tracker), ib, updates


async def test_duplicate_order_id_placed_again_with_new_ids_and_no_rejection():
	trading, ib, updates = await client_with(refuse_8_and_9)
	order = await trading.submit_order(bracket())
	assert ib.placed[:3] == [8, 9, 10]                      # refused: 8 a duplicate, its legs without a parent
	assert ib.placed[3:] == [21, 22, 23]                     # again, ten ids further up: taken
	assert order.client_order_id == "b1" and len(order.legs or ()) == 2
	assert not any(u.event == "rejected" for u in updates)  # nothing reported as rejected
	assert tracked(ib.tracker, 8) is None and tracked(ib.tracker, 21) is not None


async def test_other_refusals_are_not_placed_again():
	def margin(ib, order_id):
		t = tracked(ib.tracker, order_id)
		if t is not None and not t.ib.parent_id:
			ib.tracker._on_error(ErrorMsg(order_id, 201, "Order rejected - reason: margin"))
		elif t is not None:
			ib.tracker._on_error(ErrorMsg(order_id, 135, "Can't find order"))

	trading, ib, _ = await client_with(margin)
	with pytest.raises(IBKRError) as refused:
		await trading.submit_order(bracket())
	assert refused.value.code == 201 and ib.placed == [8, 9, 10]


async def test_duplicates_every_time_give_up():
	def always(ib, order_id):
		t = tracked(ib.tracker, order_id)
		if t is not None and not t.ib.parent_id:
			ib.tracker._on_error(ErrorMsg(order_id, 103, "Duplicate order id"))
		elif t is not None:
			ib.tracker._on_error(ErrorMsg(order_id, 135, "Can't find order"))

	trading, ib, _ = await client_with(always)
	with pytest.raises(IBKRError) as refused:
		await trading.submit_order(bracket())
	assert refused.value.code == 103 and len(ib.placed) == 3 * DUPLICATE_TRIES


async def test_outside_rth_ignored_2109_is_no_rejection():
	"""IB places a stop with outside RTH and says the attribute is ignored (2109): placed, not rejected."""
	def ignored(ib, order_id):
		t = tracked(ib.tracker, order_id)
		ib.tracker._on_error(ErrorMsg(order_id, 2109, "Order Event Warning: Attribute 'Outside Regular Trading Hours' "
			"is ignored based on the order type and destination. PlaceOrder is now being processed."))
		ib.tracker._ack(t)

	trading, ib, updates = await client_with(ignored)
	order = await trading.submit_order(OrderRequest.stop("SPY", "buy", 1, Decimal("2000"), extended_hours=True))
	assert ib.placed == [8] and order.client_order_id
	assert not any(u.event == "rejected" for u in updates)
	assert tracked(ib.tracker, 8).status != "Inactive"
