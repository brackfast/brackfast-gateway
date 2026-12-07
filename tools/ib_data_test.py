"""IB market data test through ibkrio (no Session, no orders), paper only: what the account's market data and news
subscriptions give the API.

	uv run python tools/ib_data_test.py --port 4002 [--client-id 77] [--stream 75]    # IB Gateway paper (TWS: 7497)

Sections, in order:
	lines      a market data line per symbol: the data type IB says (live / delayed), bid / ask / last, errors
	latest     ibkrio's snapshots (get_stock_latest_quotes / _trades); the last trade at most 2 min old (live)
	stream     ``--stream`` seconds of quotes, tick-by-tick trades (AllLast), real-time bars (forming every 5 s,
	           a complete 1m bar from 65 s on); the trades' lag behind this PC's clock
	history    SPY 1m / 5m / 1h / 1D / 5s bars, the newest ones recent
	ticks      SPY's historical trades and quotes of the last 2 minutes
	news       the account's news providers, headlines per symbol and from the providers' broad tapes

Outside regular hours the lines, streaming and freshness checks fail by nature: run it in regular hours. The live
user must not be logged in elsewhere (IBKR Mobile, TWS on another PC): IB gives the data to one session only, the
paper login then gets nothing (history: 162 "Trading TWS session is connected from a different IP address").
A report (markdown) and the log go to ``paper-reports/``. Exit code 1 when a check failed.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from brackfast_gateway.ibkrio import IBKR  # noqa: E402
from brackfast_gateway.ibkrio.config import IBKRConfig, is_paper_account, mask_account  # noqa: E402
from brackfast_gateway.ibkrio.models.ib import MarketDataType, TickPrice, TickSize  # noqa: E402
from brackfast_gateway.ibkrio.models.market import BarsParams, QuotesParams, TradesParams  # noqa: E402
from brackfast_gateway.ibkrio.models.stream import Bar, Error, FormingBar, Quote, Trade  # noqa: E402
from brackfast_gateway.ibkrio.protocol import Out  # noqa: E402

SYMBOLS = ["SPY", "QQQ", "AAPL", "NVDA", "TSLA", "IWM"]
STREAM = ["SPY", "AAPL", "NVDA"]
TYPES = {1: "live", 2: "frozen", 3: "delayed", 4: "delayed frozen"}
results: list[tuple[str, bool, str]] = []
warnings: list[str] = []
lines: list[str] = []


def say(text: str = "", **_) -> None:
	"""Print and keep for the report."""
	print(text, flush=True)
	lines.append(text)


def check(name: str, ok: bool, detail: str = "") -> None:
	results.append((name, ok, detail))
	say(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


class Catch(logging.Handler):
	def emit(self, record):
		warnings.append(f"{record.name}: {record.getMessage()}")


async def line_kind(ib: IBKR, symbol: str, wait: float = 4.0) -> dict:
	"""One market data line: which data type IB says (live / delayed), the tick types, errors."""
	client = ib.client
	contract = await ib.contracts.contract(symbol)
	info = {"type": None, "ticks": Counter(), "errors": [], "bid": None, "ask": None, "last": None}

	def on_msg(m):
		if isinstance(m, MarketDataType):
			info["type"] = TYPES.get(m.market_data_type, m.market_data_type)
		elif isinstance(m, (TickPrice, TickSize)):
			info["ticks"][m.tick_type] += 1
			if isinstance(m, TickPrice) and m.price > 0:
				key = {1: "bid", 66: "bid", 2: "ask", 67: "ask", 4: "last", 68: "last"}.get(m.tick_type)
				if key:
					info[key] = m.price

	def on_err(e):
		info["errors"].append(f"{e.code} {e.message}")

	req = client.next_req_id()
	client.subscribe(req, on_msg, on_err)
	client.send(Out.REQ_MKT_DATA, 11, req, *contract.wire(), False, "", False, False, "")
	await asyncio.sleep(wait)
	client.unsubscribe(req)
	client.send(Out.CANCEL_MKT_DATA, 2, req)
	return info


async def main() -> int:
	ap = argparse.ArgumentParser()
	ap.add_argument("--host", default="127.0.0.1")
	ap.add_argument("--port", type=int, default=4002)
	ap.add_argument("--client-id", type=int, default=77)
	ap.add_argument("--stream", type=float, default=60.0, help="seconds of streaming")
	args = ap.parse_args()

	reports = ROOT / "paper-reports"
	reports.mkdir(exist_ok=True)
	stem = reports / f"{datetime.now():%Y%m%d-%H%M%S}-ib-data"
	logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s",
		filename=str(stem.with_suffix(".log")), filemode="w", encoding="utf-8")
	catch = Catch(logging.WARNING)
	logging.getLogger().addHandler(catch)

	cfg = IBKRConfig(path=Path("ib-data-test"), host=args.host, port=args.port, client_id=args.client_id)
	ib = IBKR(cfg, reconnect=False)
	t0 = time.monotonic()
	await ib.open()
	acct = ib.account
	check("connect", True, f"{args.host}:{args.port} account {mask_account(acct)} in {time.monotonic() - t0:.1f} s")
	if not is_paper_account(acct):
		check("paper account", False, "not a paper account: stopped")
		await ib.close()
		return 1
	check("paper account", True)

	# -- live or delayed, per symbol ------------------------------------------------
	say("\n== market data lines (live / delayed) ==")
	kinds = await asyncio.gather(*(line_kind(ib, s) for s in SYMBOLS))
	for s, k in zip(SYMBOLS, kinds):
		ok = k["type"] == "live" and k["bid"] and k["ask"]
		check(f"line {s}", bool(ok), f"type={k['type']} bid={k['bid']} ask={k['ask']} last={k['last']} "
			f"ticks={dict(k['ticks'])} errors={k['errors']}")

	# -- snapshots through ibkrio's API --------------------------------------------
	say("\n== latest quotes / trades ==")
	t = time.monotonic()
	quotes = await ib.data.get_stock_latest_quotes(SYMBOLS)
	trades = await ib.data.get_stock_latest_trades(SYMBOLS)
	check("latest quotes", len(quotes) == len(SYMBOLS), f"{len(quotes)}/{len(SYMBOLS)} in {time.monotonic() - t:.1f} s")
	for s in SYMBOLS:
		q, tr = quotes.get(s), trades.get(s)
		spread = (q.ask_price - q.bid_price) if q else None
		say(f"   {s}: bid {q and q.bid_price} x {q and q.bid_size}  ask {q and q.ask_price} x {q and q.ask_size}  "
			f"spread {spread and round(spread, 4)}  last {tr and tr.price} @ {tr.timestamp if tr else None}")
	check("latest trades", len(trades) == len(SYMBOLS), f"{len(trades)}/{len(SYMBOLS)}")
	if trades:
		age = max((datetime.now(timezone.utc) - tr.timestamp).total_seconds() for tr in trades.values())
		check("last trade fresh (live, not 15 min delayed)", age < 120, f"oldest {age:.0f} s")

	# -- streaming -------------------------------------------------------------------
	say(f"\n== streaming {args.stream:.0f} s: quotes, tick-by-tick trades, real-time bars ==")
	counts: dict[str, Counter] = defaultdict(Counter)
	first: dict[tuple, float] = {}
	errs: list[str] = []
	bars: list[Bar] = []
	lags: list[float] = []
	start = time.monotonic()

	def note(kind):
		def h(m):
			counts[kind][m.symbol] += 1
			first.setdefault((kind, m.symbol), time.monotonic() - start)
			if kind == "trade":
				lags.append((datetime.now(timezone.utc) - m.timestamp).total_seconds())
			if kind == "bar":
				bars.append(m)
		return h

	st = ib.stocks
	st.on(Quote, note("quote"), symbols=STREAM)
	st.on(Trade, note("trade"), symbols=STREAM)
	st.on(FormingBar, note("forming"), symbols=STREAM)
	st.on(Bar, note("bar"), symbols=STREAM)
	st.on(Error, lambda e: errs.append(f"{e.symbol}: {e.code} {e.msg}"))
	await st.start()
	await asyncio.sleep(args.stream)
	await st.stop()
	secs = time.monotonic() - start
	for kind in ("quote", "trade", "forming", "bar"):
		per = {s: counts[kind][s] for s in STREAM}
		ok = all(per.values()) if kind != "bar" or args.stream >= 65 else True
		check(f"stream {kind}", ok, f"{per}  first after "
			f"{ {s: round(first.get((kind, s), -1), 1) for s in STREAM} } s")
	qps = {s: round(counts['quote'][s] / secs, 1) for s in STREAM}
	say(f"   quotes per second: {qps}")
	if lags:
		lags.sort()
		say(f"   tick-by-tick lag (now - trade time): median {lags[len(lags) // 2]:.2f} s, max {lags[-1]:.2f} s")
		check("tick-by-tick lag < 3 s (median)", lags[len(lags) // 2] < 3)
	for b in bars[:6]:
		say(f"   bar {b.symbol} {b.timestamp:%H:%M} o {b.open} h {b.high} l {b.low} c {b.close} v {b.volume}")
	check("stream errors", not errs, "; ".join(errs[:5]))

	# -- history -------------------------------------------------------------------------
	say("\n== history (SPY) ==")
	now = datetime.now(timezone.utc)
	for tf, span, rth in (("1Min", timedelta(days=1), False), ("5Min", timedelta(days=5), False),
			("1Hour", timedelta(days=30), True), ("1Day", timedelta(days=365), True), ("5Sec", timedelta(minutes=10), False)):
		t = time.monotonic()
		try:
			got = (await ib.data.get_stock_bars(BarsParams(symbols=["SPY"], timeframe=tf, start=now - span, rth=rth)))["SPY"]
			newest = got[-1].timestamp if got else None
			age = (now - newest).total_seconds() if newest else None
			fresh = tf == "1Day" or (age is not None and age < 300 + (3600 if tf == "1Hour" else 0))
			check(f"history {tf}", bool(got) and fresh, f"{len(got)} bars, newest {newest:%m-%d %H:%M} UTC "
				f"({age:.0f} s ago) in {time.monotonic() - t:.1f} s" if got else "no bars")
		except Exception as exc:
			check(f"history {tf}", False, repr(exc))

	say("\n== historical ticks (SPY, last 2 min) ==")
	for name, call, params in (("trades", ib.data.get_stock_trades, TradesParams),
			("quotes", ib.data.get_stock_quotes, QuotesParams)):
		t = time.monotonic()
		try:
			got = (await call(params(symbols=["SPY"], start=now - timedelta(minutes=2), limit=3000), max_pages=3))["SPY"]
			check(f"historical {name}", bool(got), f"{len(got)} ticks, newest "
				f"{got[-1].timestamp:%H:%M:%S} in {time.monotonic() - t:.1f} s" if got else "none")
		except Exception as exc:
			check(f"historical {name}", False, repr(exc))

	# -- news ---------------------------------------------------------------------------------
	say("\n== news ==")
	try:
		providers = await ib.data.get_news_providers()
		check("news providers", bool(providers), ", ".join(f"{p.code} ({p.name})" for p in providers))
	except Exception as exc:
		providers = []
		check("news providers", False, repr(exc))
	if providers:
		for syms in (["AAPL"], ["NVDA", "TSLA"], []):
			t = time.monotonic()
			try:
				news = await ib.data.get_news(syms, limit=10)
				label = ",".join(syms) or "broad tapes"
				src = Counter(n.source for n in news)
				check(f"headlines {label}", bool(news), f"{len(news)} in {time.monotonic() - t:.1f} s, by provider {dict(src)}")
				for n in news[:4]:
					say(f"   {n.created_at:%m-%d %H:%M} {n.source:7} {n.headline[:90]}")
			except Exception as exc:
				check(f"headlines {','.join(syms) or 'broad tapes'}", False, repr(exc))

	await ib.close()
	say("\n== summary ==")
	failed = [r for r in results if not r[1]]
	say(f"{len(results) - len(failed)} pass, {len(failed)} fail")
	for name, _, detail in failed:
		say(f"   FAIL {name}: {detail}")
	if warnings:
		say(f"warnings in the log ({len(warnings)}):")
		for w in dict.fromkeys(warnings):
			say(f"   {w}")
	head = (f"# IB data test {datetime.now():%Y-%m-%d %H:%M}\n\n{args.host}:{args.port}, client {args.client_id}, "
		f"streaming {args.stream:.0f} s\n\n```\n")
	stem.with_suffix(".md").write_text(head + "\n".join(lines) + "\n```\n", encoding="utf-8")
	print(f"report: {stem.with_suffix('.md')}")
	return 1 if failed else 0


if __name__ == "__main__":
	sys.exit(asyncio.run(main()))
