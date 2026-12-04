"""AssetData.sector / industry: SIC codes from SEC EDGAR (stubbed: no request leaves the tests), our sectors, the file,
the SEC refusing, and the assets carrying them."""
import asyncio
from datetime import datetime, timedelta, timezone

import msgspec

from brackfast_gateway.gateway import sectors as sectors_mod
from brackfast_gateway.gateway.market import MarketRelay
from brackfast_gateway.gateway.sectors import Refused, Missing, Sectors, parse_tickers, sector_of, sec_symbol
from brackfast_gateway.protocol import ASSET_SECTORS, AssetData, Assets, decode_gateway, encode

from test_screener import NOW, StubAlpaca

UTC = timezone.utc
TICKERS = {"fields": ["cik", "name", "ticker", "exchange"], "data": [
	[1045810, "NVIDIA CORP", "NVDA", "Nasdaq"], [1067983, "BERKSHIRE", "BRK-B", "NYSE"], [1, "Otc Co", "OTCQ", "OTC"],
	[2, "S2 Inc", "S002", "Nasdaq"], [3, "S3 Inc", "S003", "NYSE"], [4, "S4 Gone", "S004", "NYSE"],
	[1045810, "NVIDIA CORP", "NVDA2", "Nasdaq"]]}
COMPANIES = {1045810: ("3674", "Semiconductors & Related Devices"), 1067983: ("6331", "Fire, Marine & Casualty Insurance"),
	2: ("2834", "Pharmaceutical Preparations"), 3: ("6770", "Blank Checks")}


class Session:
	async def __aenter__(self):
		return self

	async def __aexit__(self, *a):
		return False


class Sec:
	"""The SEC's two files; ``refuse_after``: a 403 from that many company requests on."""

	def __init__(self, refuse_after: int | None = None) -> None:
		self.urls: list[str] = []
		self.refuse_after = refuse_after

	async def get(self, session, url):
		self.urls.append(url)
		if url == sectors_mod.TICKERS_URL:
			return TICKERS
		if url.startswith(sectors_mod.EFTS_URL):
			return {"hits": {"total": {"value": 0}, "hits": []}}
		if self.refuse_after is not None and len(self.urls) > self.refuse_after + 1:
			raise Refused("403 Forbidden")
		cik = int(url.rsplit("CIK", 1)[1].split(".")[0])
		if cik not in COMPANIES:
			raise Missing(url)
		sic, title = COMPANIES[cik]
		return {"cik": f"{cik:010d}", "sic": sic, "sicDescription": title}


def make(sec, file=None, clock=lambda: NOW):
	return Sectors(file, get=sec.get, session=Session, clock=clock, rate=1000.0)


def test_sector_of_sic_codes():
	assert sector_of("3674") == "technology" and sector_of(7372) == "technology"
	assert sector_of("2834") == "health" and sector_of("8731") == "health" and sector_of("3841") == "health"
	assert sector_of("6022") == "financial" and sector_of("6798") == "real_estate" and sector_of("6770") == "blank_check"
	assert sector_of("1311") == "energy" and sector_of("4922") == "energy" and sector_of("2911") == "energy"
	assert sector_of("4911") == "utilities" and sector_of("4813") == "communication" and sector_of("2080") == "consumer_staples"
	assert sector_of("3711") == "consumer_discretionary" and sector_of("5651") == "consumer_discretionary"
	assert sector_of("5331") == "consumer_staples"
	assert sector_of("5411") == "consumer_staples" and sector_of("2840") == "consumer_staples"
	assert sector_of("3721") == "industrial" and sector_of("4011") == "industrial" and sector_of("2800") == "materials"
	assert sector_of("9995") == "other" and sector_of("") == "" and sector_of("0") == ""
	assert {sector_of(c) for c in range(100, 10000)} <= set(ASSET_SECTORS)


def test_tickers_as_alpaca_writes_them():
	assert sec_symbol("brk-b") == "BRK.B"
	got = parse_tickers(TICKERS)
	assert got["BRK.B"] == 1067983 and got["NVDA"] == got["NVDA2"] == 1045810 and "OTCQ" not in got
	assert parse_tickers({"fields": ["x"], "data": [[1]]}) == {}


async def test_filled_in_the_background_and_kept(tmp_path):
	file = tmp_path / "sec-sectors.json"
	sec = Sec()
	s = make(sec, file)
	assert s.of("NVDA") == ("", "")
	s.want(["NVDA", "NVDA2", "BRK.B", "S002", "S003", "S004", "NOPE"])
	await s._task
	assert s.of("NVDA") == ("technology", "Semiconductors & Related Devices") == s.of("NVDA2")
	assert s.of("BRK.B")[0] == "financial" and s.of("S002")[0] == "health" and s.of("S003")[0] == "blank_check"
	assert s.of("S004") == ("", "") and s.of("NOPE") == ("", "")             # no SIC at the SEC, not listed there
	assert len(sec.urls) == 1 + 5                                             # the tickers, five companies (NVDA once)
	# a new start: from the file, nothing asked
	sec2 = Sec()
	again = make(sec2, file)
	assert again.of("NVDA")[0] == "technology"
	again.want(["NVDA", "S004"])
	assert again._task is None and sec2.urls == []
	# COMPANY_KEEP later: the companies asked again; the tickers after TICKERS_KEEP
	later = make(sec2, file, clock=lambda: NOW + sectors_mod.COMPANY_KEEP + timedelta(hours=1))
	later.want(["NVDA"])
	await later._task
	assert [u for u in sec2.urls if not u.startswith(sectors_mod.EFTS_URL)] == [sectors_mod.TICKERS_URL,
		sectors_mod.COMPANY_URL.format(cik=1045810)]


async def test_refused_waits_and_keeps_what_came(tmp_path):
	now = [NOW]
	sec = Sec(refuse_after=2)
	s = make(sec, tmp_path / "f.json", clock=lambda: now[0])
	s.want(["NVDA", "BRK.B", "S002", "S003"])
	await s._task
	known = [x for x in ("NVDA", "BRK.B", "S002", "S003") if s.of(x)[0]]
	assert len(known) == 2
	s.want(["NVDA", "BRK.B", "S002", "S003"])
	assert s._task.done()                                                     # (the old one: BACKOFF not over)
	now[0] += sectors_mod.BACKOFF
	sec.refuse_after = None
	s.want(["NVDA", "BRK.B", "S002", "S003"])
	await s._task
	assert all(s.of(x)[0] for x in ("NVDA", "BRK.B", "S002", "S003"))


async def test_assets_carry_the_sectors():
	alpaca = StubAlpaca()

	async def directory(get, log):
		return {"S002": "stock", "S004": "etf"}

	sec = Sec()
	relay = MarketRelay(alpaca, publish=lambda *a: None, clock=lambda: NOW, directory=directory, sectors=make(sec))
	first = await relay.get_assets()
	assert not any(a.sector for a in first)                                   # nothing known yet: asked meanwhile
	await relay.sectors._task
	assets = {a.symbol: a for a in await relay.get_assets()}
	assert (assets["S002"].sector, assets["S002"].industry) == ("health", "Pharmaceutical Preparations")
	assert assets["S003"].sector == "blank_check" and assets["S005"].sector == ""
	assert sectors_mod.COMPANY_URL.format(cik=4) not in sec.urls             # S004 an ETF: not asked
	assert "sectors" in MarketRelay.features
	# over the wire, and an older client's / gateway's shorter arrays
	wire = decode_gateway(encode(Assets(request_id=1, assets=[assets["S002"]]))).assets[0]
	assert wire.sector == "health" and wire.industry == "Pharmaceutical Preparations"
	old = msgspec.json.decode(b'["A","A Corp","NYSE","easy","stock"]', type=AssetData)
	assert old.sector == "" and old.industry == ""


async def test_disabled_asks_nothing():
	sec = Sec()
	s = Sectors(None, get=sec.get, session=Session, enabled=False)
	s.want(["NVDA"])
	await asyncio.sleep(0)
	assert s._task is None and sec.urls == []


async def test_read_at_start_without_a_client(caplog, tmp_path):
	"""The gateway asks its assets itself after the start, so the sectors are read from the SEC without a client;
	the log says where they stand (kept, reading, done, up to date)."""
	import logging
	caplog.set_level(logging.INFO, logger="brackfast_gateway")

	async def directory(get, log):
		return {}

	sec = Sec()
	sectors = Sectors(tmp_path / "s.json", get=sec.get, session=Session, clock=lambda: NOW, rate=1000.0,
		log=logging.getLogger("brackfast_gateway.sectors"))
	assert "none kept yet" in caplog.text
	relay = MarketRelay(StubAlpaca(), publish=lambda *a: None, clock=lambda: NOW, directory=directory, sectors=sectors,
		log=logging.getLogger("brackfast_gateway.market"))
	warm = asyncio.get_running_loop().create_task(relay._warm_loop(delay=0))
	for _ in range(100):
		await asyncio.sleep(0)
		if sectors._task is not None:
			break
	await sectors._task
	assert sectors.of("S002")[0] == "health"                                  # no client asked
	assert "reading 3 companies from SEC EDGAR" in caplog.text and "sectors: done: 3 companies" in caplog.text   # (S004: none at the SEC, read too)
	warm.cancel()
	# the next round: nothing to read, the log says so
	again = asyncio.get_running_loop().create_task(relay._warm_loop(delay=0))
	for _ in range(100):
		await asyncio.sleep(0)
		if "sectors: up to date" in caplog.text:
			break
	again.cancel()
	assert "sectors: up to date, 2 of" in caplog.text
	kept = Sectors(tmp_path / "s.json", get=sec.get, session=Session, log=logging.getLogger("brackfast_gateway.sectors"))
	assert kept.of("S002")[0] == "health" and "companies kept from SEC EDGAR" in caplog.text


# -- earnings reports (8-K item 2.02) ---------------------------------------------

def filings(*rows):
	"""A submissions table: rows (form, items, acceptance UTC, accession, date filed)."""
	return {"form": [r[0] for r in rows], "items": [r[1] for r in rows], "acceptanceDateTime": [r[2] for r in rows],
		"accessionNumber": [r[3] for r in rows], "filingDate": [r[4] for r in rows]}


def test_reports_read_from_a_companys_filings():
	table = filings(("8-K", "2.02,9.01", "2026-11-02T21:30:23.000Z", "a1", "2026-11-02"),
		("8-K", "5.02", "2026-10-01T12:00:00.000Z", "a2", "2026-10-01"),
		("8-K/A", "2.02", "2026-08-01T12:00:00.000Z", "a3", "2026-08-01"),
		("8-K", "2.02", "2026-07-14T10:30:00.000Z", "a4", "2026-07-14"),
		("10-Q", "", "2026-07-31T20:00:00.000Z", "a5", "2026-07-31"),
		("8-K", "2.02", "", "a6", "2026-04-14"))
	assert sectors_mod.earnings_reports(table) == [("2026-11-02 16:30", "a1"), ("2026-07-14 06:30", "a4"),
		("2026-04-14", "a6")]                                                     # (EST / EDT; no time: the date)
	assert sectors_mod.ny_text("2026-01-15T14:00:00Z") == "2026-01-15 09:00" and sectors_mod.ny_text("x") == ""
	recent = {"filings": {"recent": {"filingDate": ["2026-01-02", "2020-05-01"]}, "files": [
		{"name": "p1.json", "filingFrom": "2015-01-01", "filingTo": "2020-04-30"},
		{"name": "p2.json", "filingFrom": "2010-01-01", "filingTo": "2014-12-31"}]}}
	assert sectors_mod.older_pages(recent, "2016-12-01") == ["p1.json"]
	assert sectors_mod.older_pages(recent, "2020-06-01") == []                 # the recent ones reach back far enough
	many = {"filings": {"recent": {"filingDate": ["2026-01-02"]}, "files": [{"name": f"p{k}", "filingTo": "2026-01-01"}
		for k in range(sectors_mod.MAX_PAGES + 1)]}}
	assert sectors_mod.older_pages(many, "2016-12-01") is None                 # too many: the full-text search
	answer = {"hits": {"total": {"value": 3}, "hits": [
		{"_id": "0001-26-1:x.htm", "_source": {"form": "8-K", "items": ["2.02", "9.01"], "ciks": ["0000000002"],
			"file_date": "2026-12-03"}},
		{"_source": {"form": "8-K", "items": ["5.02"], "ciks": ["0000000003"], "adsh": "z", "file_date": "2026-12-03"}},
		{"_source": {"form": "8-K/A", "items": ["2.02"], "ciks": ["0000000003"], "adsh": "y", "file_date": "2026-12-03"}}]}}
	assert sectors_mod.efts_reports(answer) == ([(2, "2026-12-03", "0001-26-1")], 3)
	url = sectors_mod.efts_url(datetime(2026, 12, 1).date(), datetime(2026, 12, 4).date(), 100, cik=2)
	assert "forms=8-K" in url and "startdt=2026-12-01" in url and "ciks=0000000002" in url and "from=100" in url


class EarnSec(Sec):
	"""Companies with filings: S002 a few reports in its recent ones and an older page, NVDA (1045810) so many
	filings that its older reports come from the full-text search; the search's newest 8-Ks in ``new``."""

	def __init__(self):
		super().__init__()
		self.new: list[dict] = []
		self.fail_efts = 0                                                    # 500s before an answer

	async def get(self, session, url):
		if url.startswith(sectors_mod.EFTS_URL):
			self.urls.append(url)
			if self.fail_efts:
				self.fail_efts -= 1
				raise SimpleNamespace_error(500)
			if "ciks=0001045810" in url:
				return {"hits": {"total": {"value": 1}, "hits": [{"_source": {"form": "8-K", "items": ["2.02"],
					"ciks": ["0001045810"], "adsh": "n-old", "file_date": "2019-05-16"}}]}}
			return {"hits": {"total": {"value": len(self.new)}, "hits": self.new}}
		if url.startswith(sectors_mod.PAGE_URL.format(name="")) and not url.endswith(tuple(f"{c:010d}.json" for c in (2, 1045810))):
			self.urls.append(url)
			return filings(("8-K", "2.02", "2018-02-01T13:00:00.000Z", "s-old", "2018-02-01"))
		data = await super().get(session, url)
		if isinstance(data, dict) and "sic" in data:
			cik = int(data["cik"])
			if cik == 2:
				rows = [("8-K", "2.02", "2026-11-05T12:00:00.000Z", "s-1", "2026-11-05")] + [
					("8-K", "2.02", "2026-12-03T21:05:00.000Z", "s-2", "2026-12-03")] * (len(self.new) > 0)
				data["filings"] = {"recent": filings(*rows[::-1]), "files": [{"name": "CIK0000000002-submissions-001.json",
					"filingFrom": "2010-01-01", "filingTo": "2020-01-01"}]}
			if cik == 1045810:
				data["filings"] = {"recent": filings(("8-K", "2.02", "2026-11-17T21:20:00.000Z", "n-1", "2026-11-17")),
					"files": [{"name": f"n{k}", "filingTo": "2026-01-01"} for k in range(5)]}
		return data


class SimpleNamespace_error(Exception):
	def __init__(self, status):
		super().__init__(f"{status} Internal Server Error")
		self.status = status


async def test_earnings_reports_kept_and_found_anew(tmp_path, monkeypatch):
	monkeypatch.setattr(sectors_mod, "RETRY_PAUSE", 0.0)
	now = [NOW]
	sec = EarnSec()
	file = tmp_path / "s.json"
	s = Sectors(file, get=sec.get, session=Session, clock=lambda: now[0], rate=1000.0)
	s.want(["S002", "NVDA", "S004"])
	await s._task
	assert s.earnings(["S002", "NVDA", "S004", "NOPE"]) == {
		"S002": ["2018-02-01 08:00", "2026-11-05 07:00"],                          # an older page's, the recent one's
		"NVDA": ["2019-05-16", "2026-11-17 16:20"],                                # the search's: the date alone
		"S004": []}                                                                # (no company at the SEC: none)
	assert s.scanned == NOW and s.report_count() == 4
	assert sorted(s.earnings([])) == ["NVDA", "NVDA2", "S002", "S004"]           # every symbol read
	# the next look: a new 2.02 of S002 found by the full-text search (once after two 500s): S002 read again
	sec.new = [{"_source": {"form": "8-K", "items": ["2.02"], "ciks": ["0000000002"], "adsh": "s-2",
		"file_date": "2026-12-03"}}]
	sec.fail_efts = 2
	sec.urls.clear()
	now[0] = NOW + sectors_mod.EARN_SCAN
	s.want(["S002", "NVDA", "S004"])
	await s._task
	assert s.earnings(["S002"])["S002"] == ["2018-02-01 08:00", "2026-11-05 07:00", "2026-12-03 16:05"]
	assert sum(u.startswith(sectors_mod.EFTS_URL) for u in sec.urls) == 3
	assert [u for u in sec.urls if "CIK" in u] == [sectors_mod.COMPANY_URL.format(cik=2)]   # (its older ones kept)
	# kept in the file
	again = Sectors(file, get=sec.get, session=Session, clock=lambda: now[0])
	assert again.earnings(["S002", "NVDA"]) == s.earnings(["S002", "NVDA"]) and again.scanned == now[0]
	# Clear: forgotten, the file gone
	again.clear()
	assert again.earnings([]) == {} and not file.exists()


async def test_a_file_from_before_the_earnings_reads_every_company_again(tmp_path):
	file = tmp_path / "s.json"
	sec = Sec()
	s = make(sec, file)
	s.want(["NVDA", "S002"])
	await s._task
	import json
	data = json.loads(file.read_text())
	del data["reports"]
	file.write_text(json.dumps(data))
	sec2 = Sec()
	old = make(sec2, file)
	assert old.of("NVDA")[0] == "technology" and old.earnings(["NVDA"]) == {}
	old.want(["NVDA", "S002"])
	await old._task
	assert sorted(u for u in sec2.urls if "CIK" in u) == [sectors_mod.COMPANY_URL.format(cik=2),
		sectors_mod.COMPANY_URL.format(cik=1045810)]


async def test_the_gateway_answers_earnings():
	from types import SimpleNamespace
	from brackfast_gateway.gateway.core import GatewayCore
	from brackfast_gateway.protocol import Earnings, GetEarnings, decode_client
	sent = []
	client = SimpleNamespace(send=sent.append)
	sectors = SimpleNamespace(earnings=lambda symbols: {s: ["2026-11-02 16:30"] for s in symbols or ["ALL"]})
	core = SimpleNamespace(market=SimpleNamespace(provider="Alpaca", features=("earnings",), sectors=sectors))
	GatewayCore._get_earnings(core, GetEarnings(request_id=1, symbols=["aapl", "not a symbol!"]), client)
	assert sent[-1].request_id == 1 and sent[-1].earnings == {"AAPL": ["2026-11-02 16:30"]} and not sent[-1].text
	GatewayCore._get_earnings(core, GetEarnings(request_id=2, symbols=[]), client)
	assert sent[-1].earnings == {"ALL": ["2026-11-02 16:30"]}
	core.market.features = ()
	GatewayCore._get_earnings(core, GetEarnings(request_id=3, symbols=["AAPL"]), client)
	assert sent[-1].text == "Alpaca: no earnings reports" and sent[-1].earnings == {}
	assert "earnings" in MarketRelay.features
	assert b"symbols" in encode(GetEarnings(request_id=4, symbols=[]))
	assert decode_client(encode(GetEarnings(request_id=4, symbols=["A"]))).symbols == ["A"]
	back = decode_gateway(encode(Earnings(request_id=4, earnings={"A": ["2026-11-02 16:30", "2019-05-16"]})))
	assert back.earnings == {"A": ["2026-11-02 16:30", "2019-05-16"]}
