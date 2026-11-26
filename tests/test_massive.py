"""Massive as the data side: custom bars' answers, the REST requests (against a fake Massive), the stream's
messages and its login, live bars, and the gateway on it."""
import asyncio
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web

from brackfast_gateway.gateway.core import GatewayCore
from brackfast_gateway.gateway.massive import MassiveError, MassiveRelay, bars_of, bucket, snapshot_quote
from brackfast_gateway.gateway.sim import Simulation
from brackfast_gateway.protocol import (
	PROTOCOL_VERSION, Account, Bar, Bars, Fill, GetBars, Hello, Quote, Reply, SubmitBracket, Subscribe, Welcome,
)

from test_gateway import Conn, free_port

UTC = timezone.utc
NOW = datetime(2026, 11, 24, 18, 0, tzinfo=UTC)          # Tuesday 13:00 New York
KEY = "test-massive-key-123"


def ms(*a) -> int:
	return int(datetime(*a, tzinfo=UTC).timestamp() * 1000)


def row(t, o, h, l, c, v):
	return {"t": t, "o": o, "h": h, "l": l, "c": c, "v": v, "vw": c, "n": 1}


def price(t_ms: int) -> float:
	return 100 + (t_ms // 60_000) % 300 / 10


def test_bars_of_custom_bars():
	rows = [row(ms(2026, 11, 24, 14, 32), 10.5, 12, 10, 11.5, 300), row(ms(2026, 11, 24, 14, 30), 10, 11, 9, 10.5, 100),
		row(ms(2026, 11, 24, 14, 32), 10.5, 12, 10, 11.5, 300), {"t": ms(2026, 11, 24, 14, 33)}]   # desc, twice, broken
	assert [(b.ts.minute, b.open, b.close, b.volume) for b in bars_of(rows, "1m")] == [(30, 10, 10.5, 100), (32, 10.5, 11.5, 300)]
	# weekly: Massive's week starts on Sunday (New York midnight): the protocol's on Monday
	weekly = bars_of([row(ms(2026, 11, 22, 5), 5, 9, 4, 8, 1000)], "1W")
	assert [b.ts for b in weekly] == [datetime(2026, 11, 23, 5, tzinfo=UTC)]
	assert bucket(datetime(2026, 11, 24, 5, tzinfo=UTC), "1D") == datetime(2026, 11, 24, 5, tzinfo=UTC)
	assert bucket(datetime(2026, 7, 1, 4, tzinfo=UTC), "1M") == datetime(2026, 7, 1, 4, tzinfo=UTC)     # summer time
	assert bucket(datetime(2026, 11, 24, 14, 37, 20, tzinfo=UTC), "5m") == datetime(2026, 11, 24, 14, 35, tzinfo=UTC)
	assert bars_of([], "1m") == []


def test_snapshot_as_a_quote():
	q = snapshot_quote("SPY", {"lastQuote": {"p": 500.1, "P": 500.2, "s": 300, "S": 200, "t": 1764000000000000000}})
	assert (q.bid, q.ask, q.bid_size, q.ask_size) == (500.1, 500.2, 300, 200)
	q = snapshot_quote("SPY", {"lastTrade": {"p": 499.0, "t": 1764000000000000000}})
	assert q.bid == q.ask == 499.0
	assert snapshot_quote("SPY", {}) is None


class FakeMassive:
	"""Massive's REST API and stream as far as the gateway uses them: 1m bars on weekdays 14:30 to 21:00 UTC, pages
	of ``page`` bars; the stream's login and subscriptions."""

	def __init__(self, page: int = 1000) -> None:
		self.page = page
		self.requests: list[str] = []
		self.subscribed: set[str] = set()
		self.ws: web.WebSocketResponse | None = None
		self.busy = 0                                   # answers 429 that many times
		app = web.Application()
		app.router.add_get("/v2/aggs/ticker/{symbol}/range/{m}/{span}/{lo}/{hi}", self.aggs)
		app.router.add_get("/v3/reference/tickers/{symbol}", self.ticker)
		app.router.add_get("/v1/marketstatus/now", self.status)
		app.router.add_get("/v2/snapshot/locale/us/markets/stocks/tickers/{symbol}", self.snapshot)
		app.router.add_get("/stocks", self.stream)
		self.app = app

	async def __aenter__(self):
		self.runner = web.AppRunner(self.app)
		await self.runner.setup()
		self.port = free_port()
		await web.TCPSite(self.runner, "127.0.0.1", self.port).start()
		return self

	async def __aexit__(self, *exc):
		await self.runner.cleanup()

	@property
	def url(self) -> str:
		return f"http://127.0.0.1:{self.port}"

	def authorized(self, request) -> bool:
		self.requests.append(request.path)
		return request.headers.get("Authorization") == f"Bearer {KEY}"

	async def status(self, request):
		if not self.authorized(request):
			return web.json_response({"status": "ERROR", "error": "Unknown API Key"}, status=401)
		return web.json_response({"market": "open"})

	async def ticker(self, request):
		self.authorized(request)
		if request.match_info["symbol"] == "NOSUCH":
			return web.json_response({"status": "NOT_FOUND", "message": "Ticker not found."}, status=404)
		return web.json_response({"status": "OK", "results": {"ticker": request.match_info["symbol"], "name": "Test Corp"}})

	async def snapshot(self, request):
		self.authorized(request)
		return web.json_response({"status": "NOT_AUTHORIZED", "message": "You are not entitled to this data."},
			status=403)

	async def aggs(self, request):
		self.authorized(request)
		if self.busy:
			self.busy -= 1
			return web.json_response({"status": "ERROR", "error": "too many"}, status=429, headers={"Retry-After": "0"})
		info = request.match_info
		if info["symbol"] == "NOSUCH":
			return web.json_response({"status": "OK", "resultsCount": 0, "results": []})
		step = {"minute": 60_000, "hour": 3_600_000, "day": 86_400_000}[info["span"]] * int(info["m"])
		lo, hi = int(info["lo"]), int(request.query.get("cursor") or info["hi"])
		shift = 5 * 3_600_000 if step >= 86_400_000 else 0      # daily bars at New York midnight (EST: 05:00 UTC)
		rows, t = [], (hi - shift) // step * step + shift
		while t >= lo and len(rows) < self.page:
			d = datetime.fromtimestamp(t / 1000, UTC)
			if d.weekday() < 5 and (step >= 86_400_000 or 14 * 60 + 30 <= d.hour * 60 + d.minute < 21 * 60):
				p = price(t)
				rows.append(row(t, p, p + 1, p - 1, p + 0.5, 1000))
			t -= step
		body = {"status": "DELAYED", "resultsCount": len(rows), "results": rows}
		if t >= lo:
			body["next_url"] = f"{self.url}{request.path}?cursor={t}"
		return web.json_response(body)

	async def stream(self, request):
		ws = web.WebSocketResponse()
		await ws.prepare(request)
		self.ws = ws
		await ws.send_json([{"ev": "status", "status": "connected", "message": "Connected Successfully"}])
		async for msg in ws:
			data = msg.json()
			if data["action"] == "auth":
				ok = data["params"] == KEY
				await ws.send_json([{"ev": "status", "status": "auth_success" if ok else "auth_failed",
					"message": "authenticated" if ok else "authentication failed"}])
			elif data["action"] == "subscribe":
				self.subscribed |= set(data["params"].split(","))
			elif data["action"] == "unsubscribe":
				self.subscribed -= set(data["params"].split(","))
		return ws


def relay_on(fake: FakeMassive, key: str = KEY, **kw) -> tuple[MassiveRelay, list]:
	sent: list = []
	relay = MassiveRelay(key, rest_url=fake.url, stream_url=f"ws://127.0.0.1:{fake.port}/stocks", clock=lambda: NOW,
		publish=lambda kind, symbol, msg: sent.append(msg), **kw)
	return relay, sent


async def test_the_key_is_checked():
	async with FakeMassive() as fake:
		relay, _ = relay_on(fake, key="")
		try:
			await relay.check()
			raise AssertionError("no key: no start")
		except MassiveError as exc:
			assert "MASSIVE_API_KEY" in str(exc)
		await relay.stop()
		relay, _ = relay_on(fake, key="wrong-key-456")
		try:
			await relay.check()
			raise AssertionError("a wrong key: no start")
		except MassiveError as exc:
			assert "Unknown API Key" in str(exc)
		await relay.stop()
		relay, _ = relay_on(fake)
		await relay.check()
		await relay.stop()


async def test_history_across_pages():
	async with FakeMassive(page=1000) as fake:
		relay, _ = relay_on(fake)
		bars = await relay.get_bars(GetBars(request_id=1, symbol="SPY", timeframe="1m", limit=2500, end=NOW,
			start=NOW - timedelta(days=10)))
		assert bars.text == "" and bars.name == "Test Corp" and len(bars.bars) == 2500
		assert bars.bars == sorted(bars.bars, key=lambda b: b.ts) and len({b.ts for b in bars.bars}) == 2500
		assert bars.bars[-1].ts == NOW and bars.bars[-1].close == price(ms(2026, 11, 24, 18)) + 0.5
		assert sum(r.startswith("/v2/aggs") for r in fake.requests) == 3     # 1000 a page: three pages

		fake.requests.clear()
		few = await relay.get_bars(GetBars(request_id=2, symbol="SPY", timeframe="1m", limit=100, end=NOW))
		assert len(few.bars) == 100 and sum(r.startswith("/v2/aggs") for r in fake.requests) == 1
		days = await relay.get_bars(GetBars(request_id=3, symbol="SPY", timeframe="1D", limit=3, end=NOW))
		assert [b.ts.date().day for b in days.bars] == [20, 23, 24] and days.bars[-1].ts.hour == 5
		missing = await relay.get_bars(GetBars(request_id=4, symbol="NOSUCH", timeframe="5m", limit=10))
		assert missing.bars == [] and missing.name == ""
		assert "unknown timeframe" in (await relay.get_bars(GetBars(request_id=5, symbol="SPY", timeframe="3m"))).text

		fake.busy = 1                                    # too many requests: waited for, tried again
		again = await relay.get_bars(GetBars(request_id=6, symbol="QQQ", timeframe="1m", limit=10, end=NOW))
		assert len(again.bars) == 10
		quote = await relay.latest_quote("SPY")          # no snapshots in the plan: the newest 1m bar's close
		assert quote.ts == NOW and quote.bid == quote.ask == price(ms(2026, 11, 24, 18)) + 0.5
		await relay.stop()


def second(symbol, at: datetime, o, h, l, c, v):
	s = int(at.timestamp() * 1000)
	return {"ev": "A", "sym": symbol, "o": o, "h": h, "l": l, "c": c, "v": v, "s": s, "e": s + 1000}


def minute(symbol, at: datetime, o, h, l, c, v):
	s = int(at.timestamp() * 1000)
	return {"ev": "AM", "sym": symbol, "o": o, "h": h, "l": l, "c": c, "v": v, "s": s, "e": s + 60_000}


async def test_live_bars_and_quotes():
	relay = MassiveRelay(KEY, quote_interval=0.01, bar_interval=0.01, complete_delay=0.05)
	sent: list = []
	relay.publish = lambda kind, symbol, msg: sent.append(msg)
	relay._stream = asyncio.get_running_loop().create_future()     # no stream in the test
	await relay.start()
	relay.add(["SPY", "BRK.B"], quotes=True, bars=True)
	assert relay.channels() == {"A.SPY", "AM.SPY", "A.BRK.B", "AM.BRK.B"}    # delayed: no Q
	relay.on_event(second("SPY", NOW.replace(second=5), 500.0, 500.5, 499.8, 500.2, 300))
	relay.on_event(second("SPY", NOW.replace(second=20), 500.2, 501.0, 500.1, 500.9, 200))
	relay.on_event(second("SPY", NOW.replace(second=40), 500.9, 500.9, 499.5, 499.5, 100))
	relay.on_event(second("NVDA", NOW, 150, 150, 150, 150, 10))            # not subscribed
	await asyncio.sleep(0.05)
	quotes = [m for m in sent if isinstance(m, Quote)]
	assert {q.symbol for q in quotes} == {"SPY"} and quotes[-1].bid == quotes[-1].ask == 499.5
	assert (await relay.latest_quote("SPY")).bid == 499.5                  # the stream's, no request
	forming = [m for m in sent if isinstance(m, Bar)]
	assert not forming[-1].complete and (forming[-1].ts, forming[-1].open, forming[-1].high, forming[-1].low,
		forming[-1].close, forming[-1].volume) == (NOW, 500.0, 501.0, 499.5, 499.5, 600)

	sent.clear()                                         # the minute bar: complete, the forming one is done
	relay.on_event(minute("SPY", NOW, 500.0, 501.0, 499.5, 499.6, 650))
	relay.on_event(second("SPY", NOW.replace(second=59), 1, 1, 1, 1, 1))  # late: its minute is out
	await asyncio.sleep(0.03)
	bars = [m for m in sent if isinstance(m, Bar)]
	assert [(b.ts, b.close, b.volume, b.complete) for b in bars] == [(NOW, 499.6, 650, True)]

	sent.clear()                                         # a minute without its AM: completed from the second bars
	relay.on_event(second("SPY", NOW + timedelta(minutes=1), 499.6, 499.9, 499.6, 499.7, 50))
	relay.on_event(second("SPY", NOW + timedelta(minutes=2), 499.7, 499.7, 499.7, 499.7, 5))
	await asyncio.sleep(0.12)
	complete = [m for m in sent if isinstance(m, Bar) and m.complete]
	assert [(b.ts, b.open, b.close, b.volume) for b in complete] == [(NOW + timedelta(minutes=1), 499.6, 499.7, 50)]

	relay.feed = "realtime"                              # real-time: Massive's quotes, bid and ask
	assert "Q.SPY" in relay.channels()
	sent.clear()
	relay.on_event({"ev": "Q", "sym": "SPY", "bp": 499.6, "bs": 300, "ap": 499.8, "as": 200,
		"t": int(NOW.timestamp() * 1000) + 150_000})
	await asyncio.sleep(0.03)
	q = [m for m in sent if isinstance(m, Quote)][-1]
	assert (q.bid, q.ask, q.bid_size, q.ask_size) == (499.6, 499.8, 300, 200)
	relay.remove(["SPY", "BRK.B"], quotes=True, bars=True)
	assert relay.symbols == 0
	relay._stream = None
	await relay.stop()


async def test_the_stream_logs_in_and_subscribes():
	async with FakeMassive() as fake:
		relay, sent = relay_on(fake)
		await relay.start()
		relay.add(["SPY"], quotes=True, bars=True)
		for _ in range(100):
			if fake.subscribed == {"A.SPY", "AM.SPY"}:
				break
			await asyncio.sleep(0.02)
		assert relay.connected and fake.subscribed == {"A.SPY", "AM.SPY"}
		await fake.ws.send_json([minute("SPY", NOW, 1, 2, 0.5, 1.5, 10)])
		for _ in range(100):
			if any(isinstance(m, Bar) for m in sent):
				break
			await asyncio.sleep(0.02)
		assert [m.close for m in sent if isinstance(m, Bar)] == [1.5]
		relay.remove(["SPY"], quotes=True, bars=True)
		for _ in range(100):
			if not fake.subscribed:
				break
			await asyncio.sleep(0.02)
		assert fake.subscribed == set()
		await relay.stop()

		relay, _ = relay_on(fake, key="wrong-key-456")    # refused: not connected, not tried again at once
		await relay.start()
		relay.add(["SPY"], quotes=True, bars=False)
		await asyncio.sleep(0.2)
		assert not relay.connected and not relay._authenticated
		await relay.stop()


async def test_the_gateway_on_massive(tmp_path):
	async with FakeMassive() as fake:
		relay, _ = relay_on(fake, quote_interval=0.01, bar_interval=0.01)
		relay._stream = asyncio.get_running_loop().create_future()
		core = GatewayCore(market=relay, port=free_port(), simulation=Simulation(file=tmp_path / "sim.json", all_hours=True))
		await core.start()
		async with aiohttp.ClientSession() as session:
			conn = Conn(await session.ws_connect(f"ws://127.0.0.1:{core.port}/"))
			await conn.send(Hello(protocol=PROTOCOL_VERSION, client="test"))
			welcome = await conn.wait(lambda m: isinstance(m, Welcome))
			assert (welcome.broker, welcome.account) == ("simulated", "SIMULATED")
			assert (await conn.wait(lambda m: isinstance(m, Account))).equity == 100_000.0
			await conn.send(GetBars(request_id=1, symbol="spy", timeframe="5m", limit=20, end=NOW))
			bars = await conn.wait(lambda m: isinstance(m, Bars))
			assert len(bars.bars) == 20 and bars.name == "Test Corp"
			await conn.send(Subscribe(symbols=["SPY"]))
			await conn.send(SubmitBracket(id="m1", symbol="SPY", side="buy", qty=10, take_profit=150, stop_loss=50))
			assert (await conn.wait(lambda m: isinstance(m, Reply) and m.id == "m1")).ok
			fill = await conn.wait(lambda m: isinstance(m, Fill))         # the newest 1m bar's close
			assert fill.price == price(ms(2026, 11, 24, 18)) + 0.5
			relay.on_event(second("SPY", NOW + timedelta(seconds=30), 151, 151, 151, 151, 10))   # through the take profit
			exit_ = await conn.wait(lambda m: isinstance(m, Fill) and m.role == "take_profit")
			assert exit_.price == 150.0
		relay._stream = None
		await core.stop()


def test_the_key_from_the_account_file_or_the_environment(tmp_path, monkeypatch):
	from brackfast_gateway.gateway.app import TEMPLATE, massive_key
	monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
	monkeypatch.delenv("POLYGON_API_KEY", raising=False)
	cfg = tmp_path / "config.cfg"
	cfg.write_text(TEMPLATE, encoding="utf-8")
	assert massive_key(cfg) == ""                      # the template: none
	monkeypatch.setenv("MASSIVE_API_KEY", "from-the-environment")
	assert massive_key(cfg) == "from-the-environment"
	cfg.write_text(TEMPLATE.replace("api_key =", "api_key = abc123def  ; mine"), encoding="utf-8")
	assert massive_key(cfg) == "abc123def"             # the file's first
	from brackfast_gateway.alpaca import load_config
	assert load_config(cfg, require_credentials=False).environment == "paper"   # [massive] does not disturb [alpaca]
