"""Alpaca-style symbols <-> IB contracts, resolved once and cached.

"AAPL" -> stock on SMART in USD, "BRK.B" -> IB's "BRK B", "BTC/USD" -> crypto on
PAXOS. ``resolve`` asks the gateway for the contract details (conId, primary
exchange, trading hours) and keeps them for the session.
"""
from __future__ import annotations

import asyncio

from .connection import IBClient
from .errors import IBKRError
from .models.ib import Contract, ContractData, ContractDataEnd, ContractDetails, SymbolSample, SymbolSamples
from .protocol import Out

# Preferred primary exchanges when a SMART stock symbol matches several listings.
US_PRIMARY = ("NASDAQ", "NYSE", "ARCA", "AMEX", "BATS", "IEX", "PINK")


def to_contract(symbol: str) -> Contract:
	if "/" in symbol:
		base, quote = symbol.split("/", 1)
		return Contract.crypto(base, quote)
	return Contract.stock(symbol.replace(".", " "))


def symbol_of(contract: Contract) -> str:
	"""Alpaca-style symbol of an IB contract."""
	if contract.sec_type == "CRYPTO":
		return f"{contract.symbol}/{contract.currency}"
	if contract.sec_type == "STK":
		return contract.symbol.replace(" ", ".")
	return contract.local_symbol or contract.symbol


def asset_class(contract: Contract) -> str:
	return {"STK": "us_equity", "CRYPTO": "crypto", "OPT": "us_option"}.get(contract.sec_type, contract.sec_type.lower())


class Contracts:
	def __init__(self, client: IBClient):
		self._client = client
		self._details: dict[str, ContractDetails] = {}
		self._by_con_id: dict[int, ContractDetails] = {}
		self._inflight: dict[str, asyncio.Future] = {}

	def cached(self, symbol: str) -> ContractDetails | None:
		return self._details.get(symbol)

	def by_con_id(self, con_id: int) -> ContractDetails | None:
		return self._by_con_id.get(con_id)

	async def details(self, contract: Contract) -> list[ContractDetails]:
		"""All contract details matching ``contract`` (uncached)."""
		client = self._client

		def send(req_id: int) -> None:
			client.send(Out.REQ_CONTRACT_DATA, 8, req_id, *contract.wire(), contract.include_expired,
				contract.sec_id_type, contract.sec_id, "")

		items = await client.collect(send, ContractData, ContractDataEnd)
		return [item.details for item in items]

	async def search(self, pattern: str, timeout: float = 10.0) -> list[SymbolSample]:
		"""IB's symbol search (reqMatchingSymbols): up to 16 contracts whose symbol starts with ``pattern`` or whose
		name has it, every security type and country (filter them). IB allows about one a second: pace the calls."""
		client = self._client

		def send(req_id: int) -> None:
			client.send(Out.REQ_MATCHING_SYMBOLS, req_id, pattern)

		answer = await client.collect(send, SymbolSamples, single=True, timeout=timeout)
		return answer[0].samples if answer else []

	async def resolve(self, symbol: str) -> ContractDetails:
		"""Contract details of an Alpaca-style symbol (cached; IBKRError 200 when unknown)."""
		found = self._details.get(symbol)
		if found is not None:
			return found
		future = self._inflight.get(symbol)
		if future is not None:
			return await asyncio.shield(future)
		future = asyncio.get_running_loop().create_future()
		self._inflight[symbol] = future
		try:
			details = self._pick(symbol, await self.details(to_contract(symbol)))
		except BaseException as exc:
			future.set_exception(exc)
			future.exception()  # retrieved: nobody else may be waiting
			raise
		finally:
			self._inflight.pop(symbol, None)
		self._details[symbol] = details
		self._by_con_id[details.contract.con_id] = details
		future.set_result(details)
		return details

	async def contract(self, symbol: str) -> Contract:
		"""Order / market data contract: the resolved conId on SMART (crypto: its exchange)."""
		c = (await self.resolve(symbol)).contract
		exchange = c.exchange if c.sec_type == "CRYPTO" else "SMART"
		return Contract(con_id=c.con_id, symbol=c.symbol, sec_type=c.sec_type, exchange=exchange,
			primary_exchange=c.primary_exchange, currency=c.currency)

	async def resolve_many(self, symbols: list[str]) -> dict[str, ContractDetails]:
		results = await asyncio.gather(*(self.resolve(s) for s in symbols))
		return dict(zip(symbols, results))

	@staticmethod
	def _pick(symbol: str, found: list[ContractDetails]) -> ContractDetails:
		if not found:
			raise IBKRError(200, f"no contract for {symbol}")
		if len(found) == 1:
			return found[0]
		usd = [d for d in found if d.contract.currency == "USD"] or found
		for exchange in US_PRIMARY:
			for d in usd:
				if d.contract.primary_exchange == exchange:
					return d
		return usd[0]
