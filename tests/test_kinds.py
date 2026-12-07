"""AssetData.kind: Nasdaq Trader's symbol directory read, the kinds from the ETF column and the names."""
import asyncio

from brackfast_gateway.gateway import kinds
from brackfast_gateway.protocol import ASSET_KINDS

NASDAQ = """Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares
AAPL|Apple Inc. - Common Stock|Q|N|N|100|N|N
QQQ|Invesco QQQ Trust, Series 1|G|N|N|100|Y|N
AACG|ATA Creativity Global - American Depositary Shares, each representing two common shares|S|N|D|100|N|N
AACIU|Armada Acquisition Corp. III - Units|G|N|N|100|N|N
AACIW|Armada Acquisition Corp. III - Warrant|G|N|N|100|N|N
AACPR|Apogee Acquisition Corp - Rights|G|N|N|100|N|N
GAING|Gladstone Investment Corporation - 7.125% Notes due 2031|G|N|N|100|N|N
HAO|Haoxi Health Technology Limited - Class A Ord Share|S|N|N|100|N|N
ZXZZT|NASDAQ TEST STOCK|G|Y|N|100|N|N
File Creation Time: 1203202618:01|||||||
"""
OTHER = """ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol
SPY|State Street SPDR S&P 500 ETF Trust|P|SPY|Y|40|N|SPY
BRK.B|Berkshire Hathaway Inc. New Common Stock|N|BRK.B|N|40|N|BRK.B
ABR$D|Arbor Realty Trust 6.375% Series D Cumulative Redeemable Preferred Stock|N|ABRpD|N|100|N|ABR-D
ACP|abrdn Income Credit Strategies Fund Common Shares|N|ACP|N|100|N|ACP
AMJB|Alerian MLP Index ETN|P|AMJB|Y|100|N|AMJB
AB|AllianceBernstein Holding L.P.  Units|N|AB|N|100|N|AB
AAC.U|Ares Acquisition Corporation III Units, each consisting of one Class A ordinary share and one-tenth of one redeemable warrant|N|AAC.U|N|100|N|AAC=
"""


def test_the_directory_gives_each_symbol_its_kind():
	async def get(url):
		return NASDAQ if "nasdaqlisted" in url else OTHER

	found = asyncio.run(kinds.directory(get))
	assert found == {"AAPL": "stock", "QQQ": "etf", "AACG": "adr", "AACIU": "unit", "AACIW": "warrant",
		"AACPR": "right", "GAING": "note", "HAO": "stock", "SPY": "etf", "BRK.B": "stock", "ABR$D": "preferred",
		"ACP": "fund", "AMJB": "etn", "AB": "stock", "AAC.U": "unit"}           # the test issue left out
	assert set(found.values()) <= set(ASSET_KINDS)


def test_a_file_that_cannot_be_read_leaves_the_other():
	async def get(url):
		if "otherlisted" in url:
			raise OSError("no network")
		return NASDAQ

	found = asyncio.run(kinds.directory(get))
	assert found["AAPL"] == "stock" and "SPY" not in found
	assert kinds.parse("", "Symbol") == {} and kinds.parse("Nothing|here\nA|b", "Symbol") == {}


def test_kinds_from_names_alone():
	assert kinds.from_name("SPDR Gold Shares ETF") == "etf"
	assert kinds.from_name("Taiwan Semiconductor Manufacturing Co. Ltd. ADR") == "adr"
	assert kinds.from_name("Some Corp Common Stock") == "stock"
	assert kinds.from_name("Vanguard Total Bond Market Fund", etf=True) == "etf"     # an ETF's "Fund" is no closed-end fund
	assert kinds.from_name("Something") == "" and kinds.from_name("") == ""


def test_the_listing_has_names_and_exchanges():
	async def get(url):
		return NASDAQ if "nasdaqlisted" in url else OTHER

	found = asyncio.run(kinds.listing(get))
	assert found["AAPL"] == ("Apple Inc. - Common Stock", "NASDAQ", "stock")
	assert found["SPY"] == ("State Street SPDR S&P 500 ETF Trust", "ARCA", "etf")
	assert found["BRK.B"][1:] == ("NYSE", "stock") and "ZXZZT" not in found
