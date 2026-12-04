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
	assert sec2.urls == [sectors_mod.TICKERS_URL, sectors_mod.COMPANY_URL.format(cik=1045810)]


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
