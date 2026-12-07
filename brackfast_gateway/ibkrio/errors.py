from __future__ import annotations

# Codes that are notifications, not errors (farm connections, a scan's "5 items retrieved" (165), ...).
INFO_CODES = frozenset({
	165, 2100, 2103, 2104, 2105, 2106, 2107, 2108, 2109, 2119, 2150, 2157, 2158, 2168, 2169, 2170,
})
# Order warnings: the order still goes ahead.
WARNING_CODES = frozenset({
	399, 404, 2102, 2137, 2161,
})
# Connectivity between the gateway and IB.
CONNECTIVITY_LOST = 1100
CONNECTIVITY_RESTORED_DATA_LOST = 1101
CONNECTIVITY_RESTORED = 1102


class IBKRError(Exception):
	"""Error reported by the gateway for a request (``req_id``; -1 = not tied to a request)."""

	def __init__(self, code: int, message: str, req_id: int = -1, advanced: str = ""):
		super().__init__(message)
		self.code = code
		self.message = message
		self.req_id = req_id
		self.advanced = advanced

	def __str__(self) -> str:
		return f"[IB {self.code}] {self.message}"


class StreamError(Exception):
	"""Fatal stream error (e.g. connected to the wrong kind of account)."""

	def __init__(self, code: int | None, message: str):
		super().__init__(message)
		self.code = code
		self.message = message

	def __str__(self) -> str:
		return f"[stream {self.code}] {self.message}"
