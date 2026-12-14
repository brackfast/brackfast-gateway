"""AssetData.sector / industry: SIC codes from SEC EDGAR (stubbed: no request leaves the tests), our sectors, the file,
the SEC refusing, and the assets carrying them."""
import asyncio
import time
from datetime import datetime, timedelta, timezone

import msgspec
import pytest

from brackfast_gateway.gateway import sectors as sectors_mod
from brackfast_gateway.gateway.market import MarketRelay
from brackfast_gateway.gateway.sectors import Refused, Missing, Sectors, parse_tickers, sector_of, sec_symbol
from brackfast_gateway.protocol import ASSET_SECTORS, AssetData, Assets, decode_gateway, encode

from test_screener import NOW, StubAlpaca


@pytest.fixture(autouse=True)
def no_round_pause(monkeypatch):
	"""Texts not read asked again at once (not TEXT_ROUND_PAUSE later)."""
	monkeypatch.setattr(sectors_mod, "TEXT_ROUND_PAUSE", 0.0)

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


# -- which 2.02s are results (2026-12-05) -------------------------------------------------------------------------

def an_8k(item: str, other: str = "Item 9.01 Financial Statements and Exhibits. (d) Exhibits 99.1 Press release") -> str:
	"""An 8-K's text with this Item 2.02 paragraph (as ``plain_text`` gives it)."""
	return ("UNITED STATES SECURITIES AND EXCHANGE COMMISSION FORM 8-K CURRENT REPORT Item 2.02 Results of Operations "
		f"and Financial Condition. {item} {other} SIGNATURES Pursuant to the requirements of the Securities Exchange Act")


RESULTS_TEXTS = {
	"TSLA": "On October 21, 2026, Tesla, Inc. released its financial results for the quarter ended September 30, 2026 "
		"by posting its Third Quarter 2026 Update on its website. The full text of the update is attached hereto as "
		"Exhibit 99.1 and is incorporated herein by reference.",
	"AAPL": "On November 2, 2026, Apple Inc. (“Apple”) issued a press release regarding Apple’s financial results for "
		"its fourth fiscal quarter ended September 26, 2026. A copy of Apple’s press release is attached hereto as "
		"Exhibit 99.1.",
	"NVDA": "On November 17, 2026, NVIDIA Corporation, or the Company, issued a press release announcing its results for "
		"the quarter ended October 25, 2026. The press release is attached as Exhibit 99.1 and is incorporated herein by "
		"reference.",
	"WFC": "On October 13, 2026, Wells Fargo & Company (the “Company”) issued a news release regarding its results of "
		"operations and financial condition for the quarter ended September 30, 2026, and posted on its website its 3Q26 "
		"Quarterly Supplement.",
	"CUBE": "On October 29, 2026, CubeSmart (the “Company”) announced its financial results for the three and nine "
		"months ended September 30, 2026.",
	"GLXY": "On October 21, 2025, Galaxy Digital Inc. (“Galaxy”) issued a press release (the “Press Release”) regarding "
		"its financial results for the quarter ended September 30, 2025. As previously announced, Galaxy will host a "
		"conference call on October 21, 2025 at 8:30 a.m. Eastern Time to discuss its financial results.",
	"EQT": "Today, EQT Corporation (EQT) issued a news release announcing its 2017 earnings.",
	"VIAV": "On February 1, 2024, Viavi Solutions Inc. (the “Company”) reported its preliminary results for its fiscal "
		"second quarter ended December 30, 2023.",
}
OTHER_TEXTS = {
	"TSLA deliveries": "On October 2, 2026, Tesla, Inc. published the press release which is attached hereto as Exhibit "
		"99.1 and is incorporated herein by reference.",
	"PVL": "On November 18, 2026, Permianville Royalty Trust (the “Trust”) issued a press release announcing the Trust’s "
		"distribution to be paid in December 2026.",
	"SJT": "On November 19, 2026, the San Juan Basin Royalty Trust (the \"Trust\") issued a press release, a copy of which "
		"is attached hereto as Exhibit 99.1, announcing that it would not declare a monthly cash distribution.",
	"CUBE slides": "We are furnishing with this report a slide presentation (attached as Exhibit 99.1) that may be used "
		"in presentations to investors from time to time.",
	"FCN transcript": "On April 24, 2025, FTI Consulting, Inc. (“FTI Consulting” or the “Company”) held a conference call "
		"to announce financial results for the three months ended March 31, 2025. The text of the transcript is "
		"furnished as Exhibit 99.1.",
	"MLR call": "On March 6, 2025, as previously announced, Miller Industries, Inc. (“the Company”) will hold a "
		"teleconference and audio webcast to discuss its financial results from the fiscal fourth quarter and year ended "
		"December 31, 2024.",
	"LRMR cash": "On November 9, 2026, Larimar Therapeutics, Inc. (the “Company”) disclosed in an updated slide "
		"presentation that, as of September 30, 2026, the Company had approximately $128.7 million of cash.",
}


def test_which_reports_are_results():
	for name, text in RESULTS_TEXTS.items():
		kind = "preliminary" if name == "VIAV" else "results"
		assert sectors_mod.report_kind(an_8k(text)) == kind, name
	for name, text in OTHER_TEXTS.items():
		assert sectors_mod.report_kind(an_8k(text)) == "other", name
	road = ("On November 5, 2026, Construction Partners, Inc. (the “Company”) issued a press release announcing certain "
		"preliminary financial results for the fiscal year ended September 30, 2026.")
	assert sectors_mod.report_kind(an_8k(road)) == "preliminary"
	from_heading = an_8k(OTHER_TEXTS["TSLA deliveries"]).replace("Results of Operations", "Results from Operations")
	assert sectors_mod.report_kind(from_heading) == "other"
	# the 2.02 says nothing: the press release's opening decides
	plain = "On April 30, 2025, ChoiceOne Financial Services, Inc. issued the press release attached as Exhibit 99.1."
	assert sectors_mod.report_kind(an_8k(plain)) == "other"
	assert sectors_mod.report_kind(an_8k(plain), "Exhibit 99.1 ChoiceOne Financial Reports First Quarter 2025 Results "
		"MUSKEGON, Mich., April 30, 2025 - ChoiceOne today announced") == "results"
	assert sectors_mod.report_kind(an_8k(plain), "Great Elm Capital Corp. Announces First Quarter 2021 Financial "
		"Results Company to Host Quarterly Conference Call at 11:00 AM ET Today") == "results"
	deliveries = ("Exhibit 99.1 Tesla Third Quarter 2026 Production, Deliveries & Deployments In the third quarter, we "
		"produced over 464,000 vehicles, delivered over 486,000 vehicles and deployed 13.7 GWh of energy storage products. "
		"Thank you to all of our customers, employees, suppliers, shareholders and supporters who helped us achieve these "
		"results. Q3 2026 Production Deliveries *** Tesla will post its financial results for the third quarter of 2026 "
		"after market close on Wednesday, October 21, 2026.")
	assert sectors_mod.report_kind(an_8k(OTHER_TEXTS["TSLA deliveries"]), deliveries) == "other"
	for headline, kind in (("NVIDIA Announces Financial Results for Third Quarter Fiscal 2027", "results"),
			("Acme Announces Date for Fourth Quarter 2026 Results Conference Call", None),
			("Acme Reports Preliminary Fourth Quarter 2025 Results", "preliminary"),
			("REPORTS RECORD 2024 SECOND QUARTER NET SALES Schedules 2024 Second Quarter Results", None),
			("Tesla Third Quarter 2018 Update • GAAP net income of $312M", "results"),
			("Acme to Discuss Third Quarter 2026 Results on a Call", None),
			("Production results will be announced along with the rest of our financial performance when we announce Q2 "
				"earnings.", None),
			("Tesla Q4 2021 Vehicle Production & Deliveries In the fourth quarter, we achieved production of more than "
				"305,000 vehicles and deliveries of over 308,000 vehicles. In 2021, we delivered over 936,000 vehicles. "
				"Thank you to all who helped us achieve these results.", None)):
		assert sectors_mod.exhibit_kind(headline) == kind, headline
	# Item 2.02 pointing at another item: that item's text
	assert sectors_mod.report_kind(an_8k("The information set forth under", "Item 7.01 Regulation FD Disclosure. On "
		"October 21, 2026 the Company issued a press release announcing its results for the quarter ended September 30, "
		"2026.")) == "results"
	# the submission's text file: the 8-K, then its exhibit 99
	raw = ("<SEC-DOCUMENT>\n<DOCUMENT>\n<TYPE>8-K\n<TEXT>\n<html><body><p>Item 2.02 Results of Operations and Financial "
		f"Condition.</p><p>{plain}</p><p>Item 9.01 Financial Statements</p></body></html>\n</TEXT>\n</DOCUMENT>\n"
		"<DOCUMENT>\n<TYPE>EX-99.1\n<TEXT>\n<html><b>ChoiceOne Reports First Quarter 2025 Results</b>&nbsp;today\n"
		"</TEXT>\n</DOCUMENT>\n</SEC-DOCUMENT>\n")
	main, exhibit = sectors_mod.documents(raw)
	assert "ChoiceOne Financial" in main and "First Quarter" in exhibit and "8-K" not in exhibit
	assert sectors_mod.kind_of_filing(raw) == "results" and sectors_mod.enough(raw.encode())
	assert not sectors_mod.enough(raw[:200].encode())
	assert sectors_mod.filing_url(1318605, "0001628280-26-066738") == ("https://www.sec.gov/Archives/edgar/data/1318605/"
		"000162828026066738/0001628280-26-066738.txt")


def test_the_reports_a_client_gets():
	rows = [("2026-04-02 09:05", "d1", "other"),                     # deliveries
		("2026-04-22 16:10", "r1", "results"),
		("2026-04-25 16:30", "t1", "results"),                    # a transcript 3 days after: the same report
		("2026-06-20", "u1", ""),                                 # not read yet: as before
		("2026-07-01 08:00", "p1", "preliminary"),                # results 3 weeks later: left out
		("2026-07-22 16:35", "r2", "results"),
		("2026-10-21 16:41", "p2", "preliminary"),                # none after it: the company's report
		("2026-11-01 12:00", "x1", "unknown")]
	assert sectors_mod.sent_reports(rows) == ["2026-04-22 16:10", "2026-06-20", "2026-07-22 16:35", "2026-10-21 16:41",
		"2026-11-01 12:00"]


class TextSec(EarnSec):
	"""EarnSec with the filings' texts: s-old a results report, s-1 the deliveries kind, s-2 results; n-old results,
	n-1 not at the SEC (404)."""

	def __init__(self):
		super().__init__()
		self.texts: list[str] = []

	async def get_text(self, session, url):
		self.texts.append(url)
		number = url.rsplit("/", 1)[1].removesuffix(".txt")
		if number == "n-1":
			raise Missing(url)
		item = OTHER_TEXTS["TSLA deliveries"] if number == "s-1" else RESULTS_TEXTS["TSLA"]
		return f"<DOCUMENT>\n<TYPE>8-K\n<TEXT>\n{an_8k(item)}\n</TEXT>\n</DOCUMENT>\n</SEC-DOCUMENT>"


async def test_reports_read_in_the_background_only_results_sent(tmp_path, caplog):
	import json
	import logging
	caplog.set_level(logging.INFO, logger="brackfast_gateway")
	now = [NOW]
	sec = TextSec()
	file = tmp_path / "s.json"
	s = Sectors(file, get=sec.get, get_text=sec.get_text, session=Session, clock=lambda: now[0], rate=1000.0)
	s.want(["S002", "NVDA"])
	await s._task
	assert sorted(u.rsplit("/", 1)[1] for u in sec.texts) == ["n-1.txt", "n-old.txt", "s-1.txt", "s-old.txt"]
	assert s.reports[2] == [("2018-02-01 08:00", "s-old", "results"), ("2026-11-05 07:00", "s-1", "other")]
	assert s.earnings(["S002", "NVDA"]) == {"S002": ["2018-02-01 08:00"],                 # (the deliveries kind gone)
		"NVDA": ["2019-05-16", "2026-11-17 16:20"]}                                       # (n-1 unknown: kept)
	assert "to keep only results" in caplog.text and s.report_count("results") == 2
	assert s.texts() == (4, 4, 2) and s.texts_text() == "all read"
	assert "their texts 0 of 4 read (0 %)" in caplog.text and "texts read in" in caplog.text
	# a new one found by the look: classified at once with its company
	sec.new = [{"_source": {"form": "8-K", "items": ["2.02"], "ciks": ["0000000002"], "adsh": "s-2",
		"file_date": "2026-12-03"}}]
	sec.texts.clear()
	now[0] = NOW + sectors_mod.EARN_SCAN
	s.want(["S002", "NVDA"])
	await s._task
	assert [u.rsplit("/", 1)[1] for u in sec.texts] == ["s-2.txt"]
	assert s.earnings(["S002"])["S002"] == ["2018-02-01 08:00", "2026-12-03 16:05"]
	# kept with their kinds; a file from before the kinds: read again
	again = Sectors(file, get=sec.get, get_text=sec.get_text, session=Session, clock=lambda: now[0], rate=1000.0)
	assert again.reports == s.reports and not again._pending()
	data = json.loads(file.read_text())
	data["reports"] = {c: [r[:2] for r in v] for c, v in data["reports"].items()}
	del data["kinds_version"]
	file.write_text(json.dumps(data))
	old = Sectors(file, get=sec.get, get_text=sec.get_text, session=Session, clock=lambda: now[0], rate=1000.0)
	assert len(old._pending()) == 5 and old.earnings(["S002"])["S002"][1] == "2026-11-05 07:00"   # (as before, meanwhile)
	assert old.texts_text() == "0 of 5 read (0 %)"
	old.reports[2][0] = old.reports[2][0][:2] + ("results",)
	old._counts = None
	assert old.texts() == (1, 5, 1) and old.texts_text() == "1 of 5 read (20 %)"
	old._reading = (time.monotonic() - 50.0, 25, 125)                # 25 of 125 in 50 s: 100 left, 200 s
	assert old.texts_text() == "1 of 5 read (20 %), about 3 min left"
	old._reading = None
	sec.texts.clear()
	old.want(["S002", "NVDA"])
	await old._task
	assert len(sec.texts) == 4 and old.reports == s.reports                 # (one set by hand above)


async def test_texts_read_several_at_once_at_the_rate():
	"""Each answer takes a while: several asked at once (TEXTS_AT_ONCE), their starts RATE a second at most."""
	starts, running, most = [], [0], [0]

	async def get_text(session, url):
		starts.append(time.monotonic())
		running[0] += 1
		most[0] = max(most[0], running[0])
		await asyncio.sleep(0.2)
		running[0] -= 1
		return f"<DOCUMENT>\n<TYPE>8-K\n<TEXT>\n{an_8k(RESULTS_TEXTS['NVDA'])}\n</TEXT>\n</DOCUMENT>\n</SEC-DOCUMENT>"

	s = Sectors(None, get=Sec().get, get_text=get_text, session=Session, clock=lambda: NOW, rate=40.0, enabled=False)
	s.reports = {c: [(f"2026-0{1 + k % 9}-01", f"{c}-{k}", "") for k in range(10)] for c in range(1, 7)}
	s.scanned = NOW
	await s._classify(Session())
	assert s.texts() == (60, 60, 60) and len(starts) == 60 and s._reading is None
	assert most[0] >= 5                                                    # (one at a time: 1)
	# never faster than the rate (Windows wakes a sleeper some 15 ms late: a few may start together)
	assert max(sum(1 for t in starts if a <= t < a + 0.5) for a in starts) <= 40 * 0.5 + 2
	assert (len(starts) - 1) / (starts[-1] - starts[0]) <= 40 * 1.05


async def test_texts_not_read_asked_again_at_the_end(caplog):
	"""A text that times out (or loses its connection) is asked again at the end of the reading, the log saying why;
	the percentage says 100 % only when all are read."""
	import logging
	caplog.set_level(logging.INFO, logger="brackfast_gateway")
	tries: dict[str, int] = {}

	async def get_text(session, url):
		tries[url] = tries.get(url, 0) + 1
		number = url.rsplit("/", 1)[1].removesuffix(".txt")
		if number.endswith("-0") and tries[url] <= 1 or number == "1-1":     # 1-1: never
			raise asyncio.TimeoutError()
		return f"<DOCUMENT>\n<TYPE>8-K\n<TEXT>\n{an_8k(RESULTS_TEXTS['NVDA'])}\n</TEXT>\n</DOCUMENT>\n</SEC-DOCUMENT>"

	s = Sectors(None, get=Sec().get, get_text=get_text, session=Session, clock=lambda: NOW, rate=1000.0, enabled=False)
	s.reports = {c: [(f"2026-0{1 + k}-01", f"{c}-{k}", "") for k in range(3)] for c in range(1, 5)}
	s.scanned = NOW
	await s._classify(Session())
	assert s.texts() == (11, 12, 11)                     # (the -0s read the second time)
	assert tries[sectors_mod.filing_url(1, "1-1")] == 1 + sectors_mod.TEXT_ROUNDS
	assert "5 earnings reports' texts not read (5 TimeoutError" in caplog.text
	assert "1 earnings reports' texts still not read (1 TimeoutError" in caplog.text
	assert s.texts_text().startswith("11 of 12 read (91 %)")
	s.reports[1][1] = ("2026-02-01", "1-1", "results")
	s._counts = None
	assert s.texts_text() == "all read"
	big = Sectors(None, get=Sec().get, get_text=get_text, session=Session, clock=lambda: NOW, enabled=False)
	big.reports = {1: [(f"2026-01-01", f"b-{k}", "results" if k else "") for k in range(1000)]}
	assert "(99 %)" in big.texts_text()                  # (999 of 1,000: not rounded up to 100 %)


def test_only_the_iex_feed_says_its_volumes_are_iex_only():
	from fake_broker import FakeAlpaca

	def relay(feed):
		alpaca = FakeAlpaca()
		alpaca.stock_feed = feed
		return MarketRelay(alpaca, publish=lambda *a: None)
	assert "iex_volume" in relay("iex").features and "iex_volume" in relay("").features      # "": iex, the default
	assert "iex_volume" not in relay("sip").features and "iex_volume" not in relay("delayed_sip").features
	assert "iex_volume" not in MarketRelay.features and "earnings" in relay("iex").features


def test_the_log_in_dialog_names_the_account_files_full_path(monkeypatch, tmp_path):
	import os
	from pathlib import Path
	from brackfast_gateway.gateway.window import shown_path
	monkeypatch.setattr(os, "name", "nt")
	monkeypatch.setenv("APPDATA", str(tmp_path / "Roaming"))
	assert shown_path(tmp_path / "Roaming" / "brackfastgw" / "config.cfg") == os.path.join("%APPDATA%", "brackfastgw", "config.cfg")
	assert shown_path(Path.home() / ".config" / "brackfastgw" / "config.cfg").startswith("~")
