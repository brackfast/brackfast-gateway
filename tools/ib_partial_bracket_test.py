"""What IB does to a bracket's take profit and stop loss when the entry fills only partly: a paper test through ibkrio
alone (no Brackfast Gateway, no Session). Paper accounts only; regular trading hours (the entry must be able to fill
in part, and the test closes what it bought at market).

	uv run python tools/ib_partial_bracket_test.py --symbol SOFI --qty 3000      # IB Gateway paper (TWS: --port 7497)
	uv run python tools/ib_partial_bracket_test.py --cases a,d --client-id 79

Every case first places a bracket: buy ``--qty`` at a limit at the ask, a take profit ``--distance`` % above, a stop
loss as far below. It waits for the entry to fill in part (some shares filled, some still working). An entry that
fills completely, or not at all, is undone and placed again (bigger after a complete fill). Then:

	a  the entry's rest is cancelled: do the take profit and stop loss survive, with which quantity?
	b  take profit and stop loss are changed to the filled quantity (a modify: placeOrder with the same order id)
	   while the entry still works; then the entry's limit is raised so the rest fills late: do the exits follow?
	c  the entry's quantity is lowered to the filled quantity instead of cancelling it
	d  the workaround: cancel the entry (its exits go with it), wait until IB confirmed every cancel, then a new OCO
	   (take profit + stop loss) for the filled quantity: how long the shares are unprotected

Each case is undone afterwards: its orders cancelled, its shares sold at market. Everything IB reports about the
case's orders (openOrder, orderStatus, execDetails) and the position goes into a timeline. The report (markdown) and
the log go to ``paper-reports/`` (not in the repository). Exit code 1 when a case could not be run.

How to get a partial fill on paper: IB's paper account fills a limit order from the quote's size, so an order much
bigger than the size at the ask fills in part, the rest waits. Choose a stock with a small size at the ask and a
price that keeps ``--qty`` within the paper account's buying power (e.g. 2,000 - 5,000 shares of a stock at $5 - 30).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from brackfast_gateway.ibkrio import IBKR  # noqa: E402
from brackfast_gateway.ibkrio.config import IBKRConfig, is_paper_account, mask_account  # noqa: E402
from brackfast_gateway.ibkrio.models import (  # noqa: E402
	OrderClass, OrderRequest, OrderType, ReplaceOrderRequest, StopLoss, TakeProfit,
)
from brackfast_gateway.ibkrio.models.ib import ErrorMsg, Execution, OpenOrder, OrderStatusMsg  # noqa: E402

FINAL = {"Cancelled", "ApiCancelled", "Filled", "Inactive"}
lines: list[str] = []
log = logging.getLogger("partial-bracket")


def say(text: str = "") -> None:
	print(text, flush=True)
	lines.append(text)


def cents(x: float) -> Decimal:
	return Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@dataclass
class Leg:
	"""What IB last said about one order of the case."""
	label: str                                   # entry, tp, sl (oco-tp, oco-sl for case d's new OCO)
	order_id: int = 0
	status: str = ""
	qty: Decimal = Decimal(0)                    # totalQuantity (openOrder)
	filled: Decimal = Decimal(0)
	remaining: Decimal = Decimal(0)
	parent_id: int = 0
	oca_group: str = ""

	def working(self) -> bool:
		return bool(self.status) and self.status not in FINAL

	def text(self) -> str:
		return (f"{self.label}: {self.status or '-'} qty {self.qty} filled {self.filled} remaining {self.remaining}"
			+ (f" parent {self.parent_id}" if self.parent_id else "") + (f" oca {self.oca_group}" if self.oca_group else ""))


@dataclass
class Recorder:
	"""IB's messages about the orders whose order_ref starts with ``ref``: a timeline and each order's last state."""
	ref: str
	t0: float
	timeline: list[str]                          # the case's, across its attempts
	legs: dict[int, Leg] = field(default_factory=dict)
	executions: list[Execution] = field(default_factory=list)

	def label(self, order_ref: str) -> str | None:
		if not order_ref.startswith(self.ref):
			return None
		rest = order_ref[len(self.ref):]
		return {"": "entry", ".tp": "tp", ".sl": "sl", "-oco": "oco-tp", "-oco.sl": "oco-sl"}.get(rest, rest or "entry")

	def note(self, text: str) -> None:
		line = f"{time.monotonic() - self.t0:7.3f} s  {text}"
		self.timeline.append(line)
		log.info(line)

	def by_label(self, label: str) -> Leg | None:
		return next((leg for leg in self.legs.values() if leg.label == label), None)

	def __call__(self, msg) -> None:
		if isinstance(msg, OpenOrder):
			label = self.label(msg.order.order_ref)
			if label is None:
				return
			leg = self.legs.setdefault(msg.order.order_id, Leg(label, msg.order.order_id))
			leg.qty, leg.parent_id, leg.oca_group = msg.order.total_quantity, msg.order.parent_id, msg.order.oca_group
			leg.status = msg.state.status or leg.status
			self.note(f"openOrder   {label:7} id {leg.order_id} {msg.order.action} {msg.order.order_type} qty "
				f"{leg.qty} status {msg.state.status}" + (f" parent {leg.parent_id}" if leg.parent_id else "")
				+ (f" oca {leg.oca_group}" if leg.oca_group else ""))
		elif isinstance(msg, OrderStatusMsg):
			leg = self.legs.get(msg.order_id)
			if leg is None:
				return
			leg.status, leg.filled, leg.remaining = msg.status, msg.filled, msg.remaining
			self.note(f"orderStatus {leg.label:7} id {leg.order_id} {msg.status} filled {msg.filled} remaining "
				f"{msg.remaining}" + (f" why held {msg.why_held}" if msg.why_held else ""))
		elif isinstance(msg, Execution):
			label = self.label(msg.order_ref)
			if label is None or any(e.exec_id == msg.exec_id for e in self.executions):
				return
			self.executions.append(msg)
			self.note(f"execDetails {label:7} id {msg.order_id} {msg.side} {msg.shares} @ {msg.price} cum {msg.cum_qty}")
		elif isinstance(msg, ErrorMsg):
			leg = self.legs.get(msg.req_id)
			if leg is not None:
				self.note(f"error       {leg.label:7} id {leg.order_id} {msg.code} {msg.message}")


class Case:
	def __init__(self, ib: IBKR, args, name: str) -> None:
		self.ib, self.args, self.name = ib, args, name
		self.base = f"pbt-{name}-{uuid.uuid4().hex[:6]}"
		self.ref = self.base
		self.t0, self.timeline = time.monotonic(), []
		self.rec = Recorder(self.ref, self.t0, self.timeline)
		self.tp_price = self.sl_price = None
		self.result: list[str] = []

	@property
	def trading(self):
		return self.ib.trading

	async def wait(self, seconds: float, until=lambda: False) -> bool:
		end = time.monotonic() + seconds
		while time.monotonic() < end:
			if until():
				return True
			await asyncio.sleep(0.05)
		return until()

	async def position(self) -> Decimal:
		for p in await self.trading.get_positions():
			if p.symbol == self.args.symbol:
				return Decimal(str(p.qty))
		return Decimal(0)

	def leg(self, label: str) -> Leg:
		return self.rec.by_label(label) or Leg(label)

	def protection(self, position: Decimal, *labels: str) -> str:
		"""How the position's shares are covered by the working exits: each exit's quantity against the position."""
		parts = []
		for label in labels:
			leg = self.leg(label)
			cover = leg.remaining if leg.working() and leg.remaining else (leg.qty if leg.working() else Decimal(0))
			verdict = "none" if not cover else "exact" if cover == position else "under" if cover < position else "OVER"
			parts.append(f"{label} {cover} ({verdict})")
		return f"position {position}: " + ", ".join(parts)

	def _listen(self, ref: str) -> None:
		self.ib.client.remove_listener(self.rec)
		self.ref = ref
		self.rec = Recorder(ref, self.t0, self.timeline)
		self.ib.client.add_listener(self.rec)

	def ib_id(self, label: str) -> str:
		"""ibkrio's id of one of the case's orders (found by its order_ref)."""
		ref = self.ref + {"entry": "", "tp": ".tp", "sl": ".sl", "oco-tp": "-oco", "oco-sl": "-oco.sl"}[label]
		found = self.trading._tracker.by_client_order_id(ref)
		if found is None:
			raise RuntimeError(f"no order {ref}")
		return found.id

	async def place(self, qty: int, attempt: int) -> str:
		"""The bracket, at the ask. -> "partial", "full" (all filled: undone) or "none" (nothing filled: undone)."""
		self._listen(f"{self.base}-{attempt}")
		quote = (await self.ib.data.get_stock_latest_quotes([self.args.symbol])).get(self.args.symbol)
		if quote is None or not quote.ask_price:
			raise RuntimeError(f"no quote for {self.args.symbol}")
		price = cents(quote.ask_price)
		d = Decimal(str(self.args.distance)) / 100
		req = OrderRequest(symbol=self.args.symbol, side="buy", type=OrderType.LIMIT, time_in_force="day",
			qty=Decimal(qty), limit_price=price, client_order_id=self.ref, order_class=OrderClass.BRACKET,
			take_profit=TakeProfit(limit_price=cents(float(price * (1 + d)))),
			stop_loss=StopLoss(stop_price=cents(float(price * (1 - d)))))
		self.tp_price, self.sl_price = req.take_profit.limit_price, req.stop_loss.stop_price
		self.rec.note(f"place bracket {self.ref}: buy {qty} {self.args.symbol} limit {price} (ask {quote.ask_price} x "
			f"{quote.ask_size}), tp {self.tp_price}, sl {self.sl_price}")
		await self.trading.submit_order(req)
		entry = lambda: self.leg("entry")
		await self.wait(self.args.wait, lambda: entry().filled > 0)
		await asyncio.sleep(0.3)                                # a fill's rest may follow at once
		e = entry()
		if 0 < e.filled < Decimal(qty) and e.working():
			return "partial"
		await self.undo()
		return "full" if e.filled >= Decimal(qty) else "none"

	async def undo(self) -> None:
		"""The case's working orders cancelled, its shares sold at market."""
		for leg in list(self.rec.legs.values()):
			if leg.working():
				try:
					await self.trading.cancel_order(self.ib_id(leg.label))
				except Exception as exc:
					self.rec.note(f"undo: cancel {leg.label}: {exc}")
		await self.wait(10, lambda: not any(leg.working() for leg in self.rec.legs.values()))
		if await self.position() != 0:
			try:
				await self.trading.close_position(self.args.symbol)
			except Exception as exc:
				self.rec.note(f"undo: close {self.args.symbol}: {exc}")
			for _ in range(60):
				if await self.position() == 0:
					break
				await asyncio.sleep(0.5)
		self.rec.note(f"undone: position {await self.position()}")

	async def run(self) -> bool:
		say(f"\n== case {self.name} ==")
		try:
			qty, outcome = self.args.qty, ""
			for attempt in range(1, self.args.tries + 1):
				outcome = await self.place(qty, attempt)
				self.rec.note(f"attempt {attempt}: {outcome}")
				if outcome == "partial":
					break
				if outcome == "full":
					qty *= 3
			if outcome != "partial":
				self.result.append(f"no partial fill after {self.args.tries} tries (last: {outcome})")
				return False
			await getattr(self, f"case_{self.name}")()
			return True
		finally:
			await self.undo()
			self.ib.client.remove_listener(self.rec)
			say("\n".join(f"   {r}" for r in self.result))
			say("   timeline:")
			say("\n".join(f"     {line}" for line in self.timeline))

	async def snapshot(self, what: str, *labels: str) -> None:
		pos = await self.position()
		self.result.append(f"{what}: " + "; ".join(self.leg(label).text() for label in labels))
		self.result.append(f"   {self.protection(pos, *[l for l in labels if l != 'entry'])}")

	async def case_a(self) -> None:
		filled = self.leg("entry").filled
		await self.snapshot(f"partly filled ({filled})", "entry", "tp", "sl")
		self.rec.note("cancel the entry's rest")
		await self.trading.cancel_order(self.ib_id("entry"))
		await self.wait(self.args.observe, lambda: False)
		await self.snapshot("after cancelling the entry's rest", "entry", "tp", "sl")

	async def case_b(self) -> None:
		filled = self.leg("entry").filled
		await self.snapshot(f"partly filled ({filled})", "entry", "tp", "sl")
		self.rec.note(f"modify tp and sl to the filled qty {filled}")
		for label in ("tp", "sl"):
			try:
				await self.trading.replace_order(self.ib_id(label), ReplaceOrderRequest(qty=filled))
			except Exception as exc:
				self.result.append(f"modify {label}: {exc}")
		await self.wait(self.args.observe, lambda: False)
		await self.snapshot("exits resized while the entry works", "entry", "tp", "sl")
		quote = (await self.ib.data.get_stock_latest_quotes([self.args.symbol])).get(self.args.symbol)
		late = cents(quote.ask_price * 1.01) if quote else None
		if late is not None and self.leg("entry").working():
			self.rec.note(f"raise the entry's limit to {late}: the rest fills late")
			try:
				await self.trading.replace_order(self.ib_id("entry"), ReplaceOrderRequest(limit_price=late))
			except Exception as exc:                         # filled meanwhile
				self.result.append(f"raise the entry's limit: {exc}")
			await self.wait(self.args.observe, lambda: not self.leg("entry").working())
			await asyncio.sleep(2)
		elif late is not None:
			self.result.append("the entry's rest filled by itself before the late fill was forced")
		await self.snapshot("after the late fill", "entry", "tp", "sl")

	async def case_c(self) -> None:
		filled = self.leg("entry").filled
		await self.snapshot(f"partly filled ({filled})", "entry", "tp", "sl")
		self.rec.note(f"lower the entry's qty to the filled qty {filled}")
		try:
			await self.trading.replace_order(self.ib_id("entry"), ReplaceOrderRequest(qty=filled))
		except Exception as exc:
			self.result.append(f"modify entry: {exc}")
		await self.wait(self.args.observe, lambda: False)
		await self.snapshot("after lowering the entry's qty", "entry", "tp", "sl")

	async def case_d(self) -> None:
		filled = self.leg("entry").filled
		await self.snapshot(f"partly filled ({filled})", "entry", "tp", "sl")
		tp, sl = self.leg("tp"), self.leg("sl")
		self.rec.note("cancel the entry (its exits go with it)")
		t_cancel = time.monotonic()
		await self.trading.cancel_order(self.ib_id("entry"))
		gone_all = await self.wait(self.args.exits_wait,
			lambda: not any(self.leg(l).working() for l in ("entry", "tp", "sl")))
		gone = time.monotonic()
		filled = self.leg("entry").filled                    # a fill may have come before the cancel
		if not gone_all:
			kept = [self.leg(l).text() for l in ("tp", "sl") if self.leg(l).working()]
			self.result.append(f"the exits did not go with the entry: {self.args.exits_wait:g} s after its cancel still "
				f"working: {'; '.join(kept)}")
		self.rec.note(f"{'all cancelled' if gone_all else 'exits still working'}; new OCO for {filled}")
		req = OrderRequest(symbol=self.args.symbol, side="sell", type=OrderType.LIMIT, time_in_force="day", qty=filled,
			client_order_id=f"{self.ref}-oco", order_class=OrderClass.OCO,
			take_profit=TakeProfit(limit_price=self.tp_price), stop_loss=StopLoss(stop_price=self.sl_price))
		await self.trading.submit_order(req)
		await self.wait(10, lambda: self.leg("oco-sl").status in ("Submitted", "PreSubmitted"))
		protected = time.monotonic()
		if gone_all:
			self.result.append(f"exits gone {gone - t_cancel:.2f} s after the cancel; the new OCO working "
				f"{protected - gone:.2f} s later: {protected - t_cancel:.2f} s from the cancel without a working stop"
				f" (tp was {tp.status}, sl was {sl.status} before)")
		await self.snapshot("after the new OCO", "entry", "tp", "sl", "oco-tp", "oco-sl")
		pos = await self.position()
		cover = sum(self.leg(l).remaining for l in ("sl", "oco-sl") if self.leg(l).working())
		self.result.append(f"stop losses working together: {cover} for a position of {pos}"
			+ (" (OVER-covered: both stops filling would sell more than is held)" if cover > pos else ""))


async def main() -> int:
	ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
	ap.add_argument("--host", default="127.0.0.1")
	ap.add_argument("--port", type=int, default=4002)
	ap.add_argument("--client-id", type=int, default=79, help="not the Brackfast Gateway's (31)")
	ap.add_argument("--symbol", required=True)
	ap.add_argument("--qty", type=int, required=True, help="the entry's shares: well above the size at the ask")
	ap.add_argument("--cases", default="a,b,c,d")
	ap.add_argument("--distance", type=float, default=3.0, help="take profit and stop loss, %% from the entry")
	ap.add_argument("--wait", type=float, default=20.0, help="s for the entry's first fill")
	ap.add_argument("--observe", type=float, default=10.0, help="s of IB's messages after each step")
	ap.add_argument("--tries", type=int, default=4, help="brackets placed per case until one fills in part")
	ap.add_argument("--exits-wait", type=float, default=10.0, help="case d: s to wait for the exits to go")
	ap.add_argument("--anytime", action="store_true", help="also outside regular trading hours")
	args = ap.parse_args()
	args.symbol = args.symbol.upper()

	reports = ROOT / "paper-reports"
	reports.mkdir(exist_ok=True)
	stem = reports / f"{datetime.now():%Y%m%d-%H%M%S}-ib-partial-brackets"
	logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s",
		filename=str(stem.with_suffix(".log")), filemode="w", encoding="utf-8")

	ib = IBKR(IBKRConfig(path=Path("ib-partial-bracket-test"), host=args.host, port=args.port, client_id=args.client_id),
		reconnect=False)
	await ib.open()
	ok = True
	try:
		say(f"# IB partial bracket fills, {datetime.now():%Y-%m-%d %H:%M}")
		say(f"account {mask_account(ib.account)}, {args.symbol}, qty {args.qty}, client id {args.client_id}")
		if not is_paper_account(ib.account):
			say("not a paper account: stopped")
			return 1
		clock = await ib.trading.get_clock()
		if not clock.is_open and not args.anytime:
			say(f"the market is closed (opens {clock.next_open:%Y-%m-%d %H:%M %Z}): stopped (--anytime to run anyway)")
			return 1
		if await Case(ib, args, "x").position() != 0:
			say(f"a position in {args.symbol} exists already: choose another symbol (the test sells what it bought)")
			return 1
		for name in args.cases.split(","):
			name = name.strip()
			if name not in "abcd" or not name:
				say(f"unknown case {name!r}")
				ok = False
				continue
			ok = await Case(ib, args, name).run() and ok
	finally:
		await ib.close()
		stem.with_suffix(".md").write_text("\n".join(lines) + "\n", encoding="utf-8")
		print(f"\nreport: {stem.with_suffix('.md')}")
	return 0 if ok else 1


if __name__ == "__main__":
	sys.exit(asyncio.run(main()))
