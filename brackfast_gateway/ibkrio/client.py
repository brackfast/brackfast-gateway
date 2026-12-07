"""``IBKR`` facade: one gateway connection, alpacio's attributes on top of it."""
from __future__ import annotations

import os

from .config import IBKRConfig, is_paper_account, load_config
from .connection import IBClient
from .contracts import Contracts
from .market_data import MarketDataClient
from .scanner import Scanner
from .orders import OrderTracker
from .streams import StockDataStream, TradingStream
from .trading import TradingClient


class IBKR:
	"""
	ibkr = IBKR("paper.cfg")                  # one config file per account (see config.py)
	ibkr = IBKR("paper.cfg", client_id=7)      # override a setting from the file

	account = await ibkr.trading.get_account()
	ibkr.stocks.on(Bar, on_bar, symbols=["AAPL"])
	await ibkr.stocks.start()
	...
	await ibkr.close()

	The same attributes as ``alpacio.Alpaca``: ``trading``, ``data``, ``stocks``,
	``orders``, ``environment``. Everything shares one connection to the gateway,
	opened on the first request (or ``open()``); ``ibkr.client`` is that
	connection for IB requests ibkrio does not wrap yet. ``async with IBKR(...)`` works too.
	"""

	def __init__(
		self,
		config: str | os.PathLike | IBKRConfig,     # a config file, or the config itself (no file)
		*,
		client_id: int | None = None,
		host: str | None = None,
		port: int | None = None,
		account: str | None = None,
		timeout: float | None = None,
		reconnect: bool = True,
		history_at_once: int = 1,                   # history requests open at a time (IB Gateway answers several, TWS one)
	):
		self.config: IBKRConfig = config if isinstance(config, IBKRConfig) else load_config(config)
		cfg = self.config
		self.client = IBClient(
			host or cfg.host, port or cfg.port, cfg.client_id if client_id is None else client_id,
			environment=cfg.environment, account=account or cfg.account,
			market_data_type=cfg.market_data_type, timeout=timeout or cfg.timeout, reconnect=reconnect,
		)
		self.contracts = Contracts(self.client)
		self.tracker = OrderTracker(self.client.client_id)
		self.client.add_listener(self.tracker.on_message)
		self.trading = TradingClient(self.client, self.contracts, self.tracker)
		self.data = MarketDataClient(self.client, self.contracts, max_concurrent=max(1, history_at_once))
		self.scanner = Scanner(self.client)
		self._stocks: StockDataStream | None = None
		self._orders: TradingStream | None = None

	@property
	def environment(self) -> str:
		"""'paper' or 'live': the config's, else by the account the gateway is logged in to ("" before that)."""
		if self.config.environment:
			return self.config.environment
		account = self.client.account
		return ("paper" if is_paper_account(account) else "live") if account else ""

	@property
	def account(self) -> str:
		"""The account orders go to (known once connected)."""
		return self.client.account

	# -- streams (created on first access) ---------------------------------

	@property
	def stocks(self) -> StockDataStream:
		if self._stocks is None:
			self._stocks = StockDataStream(self.client, self.contracts)
		return self._stocks

	@property
	def orders(self) -> TradingStream:
		if self._orders is None:
			self._orders = TradingStream(self.client, self.tracker)
		return self._orders

	# -- lifecycle -------------------------------------------------------------

	async def open(self) -> None:
		"""Optional: connect up front."""
		await self.client.connect()

	async def close(self) -> None:
		"""Stop the streams and close the connection."""
		for stream in (self._stocks, self._orders):
			if stream is not None:
				await stream.stop()
		await self.client.close()

	async def __aenter__(self) -> IBKR:
		await self.open()
		return self

	async def __aexit__(self, *exc) -> None:
		await self.close()

	def __repr__(self) -> str:
		return f"IBKR({self.environment}, {self.config.path}, {self.client.url})"
