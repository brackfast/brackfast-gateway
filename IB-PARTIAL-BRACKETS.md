# IB brackets whose entry fills only in part

How a bracket's take profit and stop loss behave at Interactive Brokers when the entry fills only partly, and how the
Brackfast Gateway should keep the filled shares protected. This page has two parts:

1. A paper test that finds out what IB really does.
2. The order of steps proposed for the gateway, which needs the test's results.

The test ran on 2026-12-09; its results follow the test's description.

## Why

When a bracket's entry fills only partly, there are two common ways to protect the filled shares:

- **The usual workaround:** cancel the entry. Its exits go with it. Wait until every cancel is confirmed, then send
  a new OCO (take profit + stop loss) for the filled quantity. During that time the filled shares have no stop.
- **The suggestion:** modify each exit, with the same order id, to the filled quantity, and check the result
  against execDetails and the position IB reports.

Two things are open:

- What IB does with the exits when a partly filled entry's rest is cancelled.
- What happens when the rest fills late.

The gateway today:

- `IBBroker.replace` passes a quantity change straight to IB as a modify.
- `IBBroker.cancel` cancels the entry as it is.
- Nothing resizes the exits after a partial fill.

## The paper test

`tools/ib_partial_bracket_test.py` talks to IB Gateway through ibkrio alone: no Brackfast Gateway, no app. It refuses
to run on anything but a paper account, and outside regular trading hours.

Each case first gets an entry that fills in part:

1. It places a bracket: buy `--qty` shares at a limit at the ask, a take profit `--distance` % (3 %) above, a stop
   loss as far below.
2. It waits up to `--wait` s (20 s) for a fill.
3. If the entry fills completely, the bracket is undone and placed again with three times the quantity.
4. If the entry does not fill at all, it is placed again at the new ask.
5. After at most `--tries` attempts (4) it gives up.

Then the case runs:

| Case | What is done | What it shows |
| --- | --- | --- |
| a | The entry's rest is cancelled. | Do the take profit and stop loss survive, with which quantity? |
| b | Take profit and stop loss are modified to the filled quantity while the entry still works. Then the entry's limit is raised 1 % above the ask, so the rest fills late. | Does IB take a smaller quantity on a working bracket's exits? Do the exits follow the late fill, or does the position end up under-covered? |
| c | The entry's quantity is lowered to the filled quantity instead of cancelling it. | Does the entry end as Filled with its exits alive, and at which quantity? |
| d | The usual workaround: cancel the entry, wait until every cancel is confirmed, send a new OCO for the filled quantity. | How many seconds the shares have no working stop. |

Every case is undone at the end: its orders are cancelled and its shares sold at market.

The report (`paper-reports/<time>-ib-partial-brackets.md`, not in the repository) holds, per case:

- the state of entry, take profit and stop loss after each step;
- the protection of each step: each exit's quantity against the position, marked exact, under, OVER or none;
- a timeline in milliseconds of everything IB reported about the case's orders (openOrder, orderStatus,
  execDetails, errors).

### Running it

1. Log in to IB Gateway with the paper account, API on port 4002. TWS paper is `--port 7497`.
2. During regular hours (09:30 - 16:00 New York), in this folder:

   ```powershell
   uv run python tools/ib_partial_bracket_test.py --symbol SOFI --qty 3000
   ```

   - The client id is 79, so the Brackfast Gateway (31) may keep running.
   - Single cases: `--cases a,d`.

3. Choosing symbol and quantity:
   - IB's paper account fills a limit order from the quote's size. An order much bigger than the size at the ask
     therefore fills in part, and the rest waits.
   - Take a stock priced around $5 - 30 with a small size at the ask, and a quantity of several times that size
     that the paper account can afford.
   - There must be no position in that symbol yet: the test stops otherwise, because it sells what it bought.
4. If a case reports "no partial fill", run it again with a bigger `--qty` or a less liquid symbol.

## Results (IB Gateway paper, 2026-12-09, 11:30 - 11:35 New York (regular hours), UPST, 3,000 shares at the ask)

The reports are `paper-reports/20261209-1731*-ib-partial-brackets.md` and `...-1732*`, `...-1735*`.

1. **IB sizes the exits to the entry's filled quantity by itself.**
   - Before the first fill, take profit and stop loss show the entry's whole quantity, held as children
     ("PreSubmitted, why held child").
   - With every partial fill, IB sends openOrder for both with `totalQuantity` = the quantity filled so far
     (100, 200, 344, ... 3,000), and the take profit becomes Submitted.
   - IB puts the two exits into one OCA group of its own (`oca 9107871xx`), although ibkrio sends none.
2. **Case a: cancelling a partly filled entry's rest leaves its exits working for exactly the filled shares.**
   - Entry Cancelled with 300 filled; take profit and stop loss still working at 300.
   - In case d they were still working 10 s and 30 s after the entry's cancel.
   - So the exits do not go with a partly filled entry.
3. **Case b: a smaller quantity on the exits is accepted, but IB grows them again with the next fill.**
   - Modified to 100: IB took it.
   - The fills that followed moved both exits to 200, 344, ... 3,000.
   - Resizing by hand is undone by IB while the entry works.
4. **Case c: lowering the entry's quantity to the filled quantity is refused.**
   - IB answered 434 "The order size cannot be zero". The entry kept working and filled further.
   - Ending the rest of an entry means cancelling it.
5. **Case d: the workaround over-covers the position.**
   - The old exits survive the cancel (point 2), so the new OCO comes on top of them.
   - The run had 800 shares in stop losses for a position of 400. Both stops filling would have sold 400 more than
     were held.
   - The workaround is not needed at IB. The cancel of the rest is the whole job.

Caveats:

- These are IB's paper account and its simulated fills. A live account is not part of
  this test.
- The reports' "undone: position 100" in the third run was IB's position report arriving late. The account was
  flat afterwards.

## What follows for Brackfast (done 2026-12-09)

**The gateway (IB):** no new order steps are needed.

- When an app cancels a partly filled entry, `IBBroker.cancel` cancels the entry, and IB keeps the exits for
  the filled shares.
- ibkrio reports each change of an exit's quantity (openOrder with a new `totalQuantity` -> a "replaced" update),
  and the gateway publishes the exit with its new qty. The apps therefore see the exits shrink and grow with the
  fills.
- `tests/test_ib.py::test_a_partly_filled_entry_cancelled_keeps_its_exits_for_the_shares_bought` checks it with the fake IB.

**Brackfast Orders' Cancel Partial (`brackfast_orders/partial.py`):** this is the workaround of point 5.

- Today: cancel the entry. If its legs are still working 1.5 s after the entry is final ("a broker keeping them
  for the shares bought"), cancel them too. When they are gone, send a new OCO for the filled shares.
- At IB that leaves the shares without a stop for the cancel round trip plus the OCO's acknowledgement, about
  2 s or more. It does not over-cover, because the new OCO waits for the old exits to be gone.
- Now: when the entry is final and its take profit and stop loss are still working with a quantity equal to
  the entry's filled quantity, keep them and finish, with a note "the broker kept the exits for the N shares
  bought".
- The cancel and the new OCO stay for the other cases: exits gone (Alpaca), or a quantity other than the filled
  one.

## The order of steps first considered (before the results)

**Goal:** the shares an entry has filled are always covered by one working take profit and one stop loss, each
for exactly the filled quantity. The shares are never unprotected. They are never over-covered either: an exit
larger than the position would open a short position when it fills.

When the entry of a bracket has filled in part and its rest is to go away, the gateway would do the following. This
covers the user cancelling the entry, and the gateway noticing that the entry's rest was cancelled or expired:

1. **Shrink the exits first.** Modify take profit and stop loss (same order id) to the quantity filled so far. A
   fill that arrives meanwhile only leaves the exits too small, never too big. This needs case b to show that IB
   takes the smaller quantity on the exits of a still-working entry.
2. **Then end the entry without cancelling it.** Lower its quantity to the filled quantity (case c), or cancel it
   if case a shows that the exits survive a cancel of a partly filled entry.
3. **Reconcile.** Once IB reports the entry as final, compare its final filled quantity (execDetails, deduplicated
   by execution id, as today) and IB's position with the exits' quantity. If a late fill came between steps 1 and
   2, grow the exits to the final filled quantity.
4. **Fallback:** if IB refuses a step, the exits do not survive, or their quantity cannot be changed, the gateway
   uses the workaround. It places a new OCO for the filled quantity as soon as the old exits are confirmed gone,
   and reports the unprotected gap in its log.

Also:

- **A quantity change sent by an app** (`replace_order` with `qty`) on a partly filled entry gets the same
  treatment: the exits are never left larger than what can still be filled.
- **Tests:** the fake IB in `tests/fake_ib.py` gets partial fills, and each step above gets a test. Then the paper
  test runs again through the gateway.

**Open until the test ran:**

- Do the exits survive a cancel of a partly filled entry (case a)?
- Does IB grow the exits with each partial fill, or are they for the entry's whole quantity from the start?
- Does IB accept a smaller quantity on the exits while their entry still works (case b)?
