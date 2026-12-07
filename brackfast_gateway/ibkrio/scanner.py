"""IB's market scanner (reqScannerSubscription): a scan code ("TOP_PERC_GAIN", "HOT_BY_VOLUME", ...) and filters go
in, IB ranks the instruments on its own servers and sends at most 50 of them (``ScannerData``), then the whole list
again whenever it changes, until the subscription is cancelled. ``parameters`` is IB's XML of what can be asked
(instruments, locations, scan codes, filters).

``scan`` takes the first list and cancels (one request); ``subscribe`` keeps it and calls back with each list.
"""
from __future__ import annotations

import asyncio
from typing import Callable

from .connection import IBClient
from .errors import IBKRError
from .models.ib import ScannerData, ScannerParameters, ScanRow
from .protocol import Out

ROWS = 50                                     # IB's most rows a scan sends
INSTRUMENT, LOCATION = "STK", "STK.US.MAJOR"   # US stocks and ETFs on the major exchanges (no OTC)


def scan_fields(req_id: int, code: str, filters: dict[str, str | float] | None = None, *, rows: int = ROWS,
		instrument: str = INSTRUMENT, location: str = LOCATION) -> tuple:
	"""reqScannerSubscription's fields (server version >= 143: the filters as "tag=value;" options, no version
	field). The subscription's old fixed filters (above price, ...) are left empty: ``filters`` has them as IB's
	filter tags ("priceAbove", "volumeAbove", "marketCapAbove1e6", ...)."""
	options = "".join(f"{tag}={value};" for tag, value in (filters or {}).items())
	return (Out.REQ_SCANNER_SUBSCRIPTION, req_id, rows, instrument, location, code,
		"", "", "", "", "", "", "", "", "", "", "", "", "", False, "", "", "",
		options, "")


class Scanner:
	def __init__(self, client: IBClient) -> None:
		self._client = client

	async def parameters(self, timeout: float = 30.0) -> str:
		"""IB's scanner parameters (an XML document of some MB)."""
		found = await self._client.collect_global((Out.REQ_SCANNER_PARAMETERS, 1), (), ScannerParameters,
			timeout=timeout)
		return found[0].xml if found else ""

	async def scan(self, code: str, filters: dict[str, str | float] | None = None, *, rows: int = ROWS,
			instrument: str = INSTRUMENT, location: str = LOCATION, timeout: float = 20.0) -> list[ScanRow]:
		"""The scan's first list, best first (then cancelled). IBKRError: IB refused it (e.g. 162 for an unknown
		scan code or filter)."""
		client = self._client
		await client.connect()
		req_id = client.next_req_id()
		done: asyncio.Future = asyncio.get_running_loop().create_future()
		ended = []

		def on_msg(msg) -> None:
			if type(msg) is ScannerData and not done.done():
				done.set_result(msg.rows)

		def on_error(err) -> None:
			ended.append(err)
			if not done.done():
				done.set_exception(IBKRError(err.code, err.message, req_id))

		client.subscribe(req_id, on_msg, on_error)
		client.send(*scan_fields(req_id, code, filters, rows=rows, instrument=instrument, location=location))
		try:
			return await asyncio.wait_for(done, timeout)
		except asyncio.TimeoutError:
			raise TimeoutError(f"no answer to scan {code} within {timeout:.0f} s") from None
		finally:
			client.unsubscribe(req_id)
			if client.is_ready and not ended:
				client.send(Out.CANCEL_SCANNER_SUBSCRIPTION, 1, req_id)

	async def subscribe(self, code: str, on_rows: Callable[[list[ScanRow]], None],
			filters: dict[str, str | float] | None = None, *, rows: int = ROWS, instrument: str = INSTRUMENT,
			location: str = LOCATION, on_error: Callable[[object], None] = lambda err: None) -> Callable[[], None]:
		"""The scan kept: ``on_rows`` with each list IB sends. -> a function that cancels it."""
		client = self._client
		await client.connect()
		req_id = client.next_req_id()
		ended = []

		def on_msg(msg) -> None:
			if type(msg) is ScannerData:
				on_rows(msg.rows)

		def failed(err) -> None:
			ended.append(err)
			on_error(err)

		client.subscribe(req_id, on_msg, failed)
		client.send(*scan_fields(req_id, code, filters, rows=rows, instrument=instrument, location=location))

		def cancel() -> None:
			client.unsubscribe(req_id)
			if client.is_ready and not ended:
				client.send(Out.CANCEL_SCANNER_SUBSCRIPTION, 1, req_id)
				ended.append(None)

		return cancel
