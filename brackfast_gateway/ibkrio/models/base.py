from __future__ import annotations

from decimal import Decimal

import msgspec


class Model(msgspec.Struct, kw_only=True, gc=False):
	"""Base for decoded API data.

	Unknown fields are ignored, so new fields don't break decoding.
	gc=False: decoded data never contains reference cycles.
	"""


class Request(msgspec.Struct, kw_only=True, omit_defaults=True):
	"""Base for request bodies / query parameters. Unset fields are not sent."""


def dec(value: Decimal | int | float | str | None) -> Decimal | None:
	"""Convert to Decimal without float artefacts (0.1 -> Decimal('0.1'))."""
	if value is None or isinstance(value, Decimal):
		return value
	return Decimal(str(value))
