from decimal import Decimal

import msgspec
import pytest

from brackfast_gateway.alpaca import (
	BarsParams, Credentials, OrderRequest, ReplaceOrderRequest, TradeUpdateMsg, TradingMessage, load_config,
)
from brackfast_gateway.alpaca.http import encode_params
from brackfast_gateway.alpaca.models import Order


def test_bracket_request_body():
	req = OrderRequest.bracket("AAPL", "buy", 10, take_profit=201.5, stop_loss=195.1, limit_price=198.2,
		client_order_id="c1")
	body = msgspec.json.decode(msgspec.json.encode(req))
	assert body == {
		"symbol": "AAPL", "side": "buy", "type": "limit", "time_in_force": "gtc", "qty": "10",
		"limit_price": "198.2", "client_order_id": "c1", "order_class": "bracket",
		"take_profit": {"limit_price": "201.5"}, "stop_loss": {"stop_price": "195.1"},
	}


def test_market_needs_qty_or_notional():
	with pytest.raises(ValueError):
		OrderRequest.market("AAPL", "buy")
	assert msgspec.json.decode(msgspec.json.encode(ReplaceOrderRequest(limit_price=Decimal("1.5")))) == {"limit_price": "1.5"}


def test_encode_params():
	params = BarsParams(symbols=["AAPL", "MSFT"], timeframe="1Min", limit=1000)
	assert encode_params(params) == {"symbols": "AAPL,MSFT", "timeframe": "1Min", "limit": "1000", "adjustment": "split"}
	assert encode_params({"nested": True, "x": None, "empty": []}) == {"nested": "true"}


ORDER = {
	"id": "e1", "client_order_id": "c1", "symbol": "AAPL", "status": "filled", "side": "buy", "type": "limit",
	"time_in_force": "gtc", "created_at": "2026-10-28T14:30:00.123456Z", "qty": "10", "filled_qty": "10",
	"filled_avg_price": "198.19", "limit_price": "198.2", "order_class": "bracket", "some_new_field": 1,
	"legs": [
		{"id": "tp1", "client_order_id": "c1-tp", "symbol": "AAPL", "status": "new", "side": "sell",
			"type": "limit", "time_in_force": "gtc", "created_at": "2026-10-28T14:30:00Z", "limit_price": "201.5"},
		{"id": "sl1", "client_order_id": "c1-sl", "symbol": "AAPL", "status": "held", "side": "sell",
			"type": "stop", "time_in_force": "gtc", "created_at": "2026-10-28T14:30:00Z", "stop_price": "195.1"},
	],
}


def test_order_decodes_with_legs_and_unknown_fields():
	order = msgspec.json.decode(msgspec.json.encode(ORDER), type=Order)
	assert order.filled_avg_price == Decimal("198.19")
	assert not order.is_open
	assert [leg.id for leg in order.legs] == ["tp1", "sl1"]
	assert order.legs[1].is_open


def test_trade_update_message():
	raw = msgspec.json.encode({"stream": "trade_updates", "data": {
		"event": "fill", "order": ORDER, "price": "198.19", "qty": "10", "position_qty": "10",
		"timestamp": "2026-10-28T14:30:01Z"}})
	msg = msgspec.json.decode(raw, type=TradingMessage)
	assert isinstance(msg, TradeUpdateMsg)
	assert msg.data.symbol == "AAPL" and msg.data.qty == Decimal(10)


def test_config(tmp_path):
	path = tmp_path / "paper.cfg"
	path.write_text("[alpaca]\nenvironment = paper\nkey_id = PK1\nsecret_key = s3cret\n")
	config = load_config(path)
	assert config.environment == "paper" and not config.is_live
	assert config.stock_feed == "iex"
	assert "s3cret" not in repr(config.credentials)

	path.write_text("[alpaca]\nenvironment = paper\nkey_id = <your key id>\nsecret_key = x\n")
	with pytest.raises(ValueError, match="required"):
		load_config(path)
	path.write_text("[alpaca]\nkey_id = a\nsecret_key = b\n")
	with pytest.raises(ValueError, match="environment"):
		load_config(path)
	assert Credentials("a", "b").headers() == {"APCA-API-KEY-ID": "a", "APCA-API-SECRET-KEY": "b"}


def test_config_without_credentials(tmp_path):
	from brackfast_gateway.gateway.app import TEMPLATE
	path = tmp_path / "config.cfg"
	path.write_text(TEMPLATE)
	config = load_config(path, require_credentials=False)
	assert config.environment == "paper" and config.credentials is None
	with pytest.raises(ValueError, match="required"):
		load_config(path)


def test_gateway_settings(tmp_path):
	from brackfast_gateway.gateway import settings
	file = tmp_path / "settings.json"
	assert settings.load("paper", file).port_for("paper") == 4102
	settings.save("paper", settings.GatewaySettings(stock_feed="sip", port=4555, local_only=False), file)
	settings.save("live", settings.GatewaySettings(), file)
	s = settings.load("paper", file)
	assert (s.stock_feed, s.port_for("paper"), s.host) == ("sip", 4555, "0.0.0.0")
	assert settings.load("live", file).port_for("live") == 4102 and settings.load("live", file).host == "127.0.0.1"


def test_a_removed_data_source_becomes_alpaca(tmp_path):
	"""Yahoo Finance was removed (2026-11-30): a gateway set to it starts with Alpaca; its other settings stay."""
	from brackfast_gateway.gateway import settings
	file = tmp_path / "settings.json"
	file.write_bytes(msgspec.json.encode({"paper": {"data_source": "yahoo", "port": 4555}}))
	s = settings.load("paper", file)
	assert (s.data_source, s.port) == ("alpaca", 4555)


def test_local_only_exceptions(tmp_path):
	"""Local only with exceptions: the gateway listens on every interface and accepts this computer and the
	exceptions only; without local only anyone; an exception that is no IP address is not saved."""
	from brackfast_gateway.gateway import settings
	assert settings.parse_exceptions("192.168.1.20, 10.0.0.0/8;192.168.1.20  fe80::1") == [
		"192.168.1.20", "10.0.0.0/8", "fe80::1"]
	with pytest.raises(ValueError, match="nope is no IP address"):
		settings.parse_exceptions("192.168.1.20, nope")
	file = tmp_path / "settings.json"
	settings.save("paper", settings.GatewaySettings(exceptions=["192.168.1.20", "10.1.0.0/16"]), file)
	s = settings.load("paper", file)
	allowed = s.allowed()
	assert s.host == "0.0.0.0" and len(allowed) == 2
	for peer, ok in [("127.0.0.1", True), ("::1", True), ("192.168.1.20", True), ("10.1.2.3", True),
			("::ffff:192.168.1.20", True), ("192.168.1.21", False), ("10.2.0.1", False), (None, False), ("?", False)]:
		assert settings.is_allowed(peer, allowed) is ok, peer
	assert settings.GatewaySettings().host == "127.0.0.1" and settings.GatewaySettings().allowed() == []
	off = settings.GatewaySettings(local_only=False, exceptions=["192.168.1.20"])
	assert off.host == "0.0.0.0" and off.allowed() is None and settings.is_allowed("8.8.8.8", None)
