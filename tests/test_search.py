from brackfast_gateway.protocol import AssetData
from brackfast_gateway.search import AssetSearch


def test_symbol_search_order():
	search = AssetSearch()
	assets = [AssetData("AAPL", "Apple Inc."), AssetData("A", "Agilent Technologies"), AssetData("AA", "Alcoa"),
		AssetData("APP", "AppLovin"), AssetData("PINE", "Pineapple Holdings"), AssetData("MSFT", "Microsoft")]
	assert search(None, "A") == [] and search(assets, " ") == []
	assert [a.symbol for a in search(assets, "a")] == ["A", "AA", "APP", "AAPL"]      # one letter: symbols only
	assert [a.symbol for a in search(assets, "APP")] == ["APP", "AAPL", "PINE"]       # symbol, word start, inside
	assert [a.symbol for a in search(assets, "micro")] == ["MSFT"]
	assert len(search(assets, "A", limit=2)) == 2
	assert search(assets, "a") is search(assets, "A ")                               # the last answer kept
	classes = [AssetData("BRKR", "Bruker"), AssetData("BRK.B", "Berkshire B"), AssetData("BRKC", "x"), AssetData("BRK.A", "Berkshire A")]
	assert [a.symbol for a in search(classes, "brk")] == ["BRK.B", "BRK.A", "BRKC", "BRKR"]     # share classes first
