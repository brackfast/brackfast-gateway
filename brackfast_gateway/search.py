"""Symbol search over a list of assets: what a symbol box shows while a symbol is typed (the gateway's answer to
``SearchSymbols``; Brackfast Orders and Brackfast Charts filter their own lists with it too)."""
from __future__ import annotations

from typing import Any

SEARCH_LIMIT = 10                                   # matches at most


class AssetSearch:
	"""The assets matching what is typed, best first: the symbol itself (its share classes too: BRK -> BRK.A, BRK.B),
	symbols starting with it (shorter first), then names with a word starting with it, then names containing it (from
	two characters). The index (the names upper case) is made once per list, the last query's answer kept (a box
	asks every frame while it is open)."""

	def __init__(self) -> None:
		self._index: tuple[Any, list] = (None, [])           # (the asset list, [(asset, NAME)])
		self._last: tuple[Any, list] = (None, [])            # the last query and its answer

	def __call__(self, assets: list | None, query: str, limit: int = SEARCH_LIMIT) -> list:
		q = query.strip().upper()
		if not q or not assets:
			return []
		key = (q, limit, id(assets))
		if self._last[0] == key:
			return self._last[1]
		if self._index[0] is not assets:
			self._index = (assets, [(a, a.name.upper()) for a in assets])
		exact, prefix, word, inside = [], [], [], []
		for a, name in self._index[1]:
			if a.symbol == q or a.symbol.split(".")[0] == q:
				exact.append(a)
			elif a.symbol.startswith(q):
				prefix.append(a)
			elif len(q) >= 2 and q in name:
				(word if name.startswith(q) or f" {q}" in name else inside).append(a)
		prefix.sort(key=lambda a: (len(a.symbol), a.symbol))
		found = (exact + prefix + word + inside)[:limit]
		self._last = (key, found)
		return found
