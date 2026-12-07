"""Type-keyed handler registry with inline (sync) and async handlers.

- sync function: called inline, right inside the websocket frame callback.
  Zero scheduling overhead; must be fast and must not block.
- async function: scheduled as a task per message (concurrent, no ordering
  guarantee between messages).
- async + sequential=True: messages go through a per-handler queue and are
  awaited one at a time, in arrival order. Use this when ordering matters
  (e.g. partial_fill before fill).

Handler exceptions are logged and never reach the websocket layer.
"""
from __future__ import annotations

import asyncio
import inspect
import logging
from typing import Any, Awaitable, Callable, TypeVar

M = TypeVar("M")
Handler = Callable[[M], None] | Callable[[M], Awaitable[None]]
Predicate = Callable[[Any], bool]


def is_async_callable(func: Callable) -> bool:
	if inspect.iscoroutinefunction(func):
		return True
	call = getattr(func, "__call__", None)
	return call is not None and inspect.iscoroutinefunction(call)


class HandlerHandle:
	"""Returned by ``add``; pass to ``remove`` to unregister."""

	__slots__ = ("msg_type", "func", "is_async", "predicate", "sequential", "queue", "worker")

	def __init__(self, msg_type: type, func: Handler, predicate: Predicate | None, sequential: bool):
		self.msg_type = msg_type
		self.func = func
		self.is_async = is_async_callable(func)
		self.predicate = predicate
		self.sequential = sequential and self.is_async
		self.queue: asyncio.Queue | None = None
		self.worker: asyncio.Task | None = None

	def __repr__(self) -> str:
		kind = "sequential" if self.sequential else ("async" if self.is_async else "inline")
		name = getattr(self.func, "__qualname__", repr(self.func))
		return f"<HandlerHandle {self.msg_type.__name__} -> {name} ({kind})>"


class HandlerRegistry:
	def __init__(self, logger: logging.Logger | None = None):
		self._log = logger or logging.getLogger("ibkrio.handlers")
		self._by_type: dict[type, list[HandlerHandle]] = {}
		self._tasks: set[asyncio.Task] = set()

	def add(self, msg_type: type, func: Handler, *, predicate: Predicate | None = None,
			sequential: bool = False) -> HandlerHandle:
		handle = HandlerHandle(msg_type, func, predicate, sequential)
		# copy-on-write so dispatch can iterate without guarding against mutation
		self._by_type[msg_type] = [*self._by_type.get(msg_type, ()), handle]
		return handle

	def remove(self, handle: HandlerHandle) -> bool:
		handles = self._by_type.get(handle.msg_type)
		if not handles or handle not in handles:
			return False
		rest = [h for h in handles if h is not handle]
		if rest:
			self._by_type[handle.msg_type] = rest
		else:
			del self._by_type[handle.msg_type]
		if handle.worker is not None:
			handle.worker.cancel()
			handle.worker = None
		return True

	def has(self, msg_type: type) -> bool:
		return msg_type in self._by_type

	def handles(self, msg_type: type | None = None) -> list[HandlerHandle]:
		if msg_type is not None:
			return list(self._by_type.get(msg_type, ()))
		return [h for hs in self._by_type.values() for h in hs]

	def dispatch(self, msg: Any) -> None:
		handles = self._by_type.get(type(msg))
		if not handles:
			return
		for h in handles:
			if h.predicate is not None:
				try:
					if not h.predicate(msg):
						continue
				except Exception:
					self._log.exception("predicate of %r failed", h)
					continue
			if not h.is_async:
				try:
					h.func(msg)
				except Exception:
					self._log.exception("handler %r failed", h)
			elif h.sequential:
				if h.worker is None or h.worker.done():
					h.queue = h.queue or asyncio.Queue()
					h.worker = asyncio.get_running_loop().create_task(self._worker(h))
				h.queue.put_nowait(msg)  # type: ignore[union-attr]
			else:
				task = asyncio.get_running_loop().create_task(self._run(h, msg))
				self._tasks.add(task)
				task.add_done_callback(self._tasks.discard)

	async def _run(self, h: HandlerHandle, msg: Any) -> None:
		try:
			await h.func(msg)  # type: ignore[misc]
		except Exception:
			self._log.exception("handler %r failed", h)

	async def _worker(self, h: HandlerHandle) -> None:
		queue = h.queue
		assert queue is not None
		while True:
			msg = await queue.get()
			try:
				await h.func(msg)  # type: ignore[misc]
			except Exception:
				self._log.exception("handler %r failed", h)
			finally:
				queue.task_done()

	async def drain(self) -> None:
		"""Wait until all queued / in-flight async handler calls have finished."""
		for h in self.handles():
			if h.queue is not None and h.worker is not None and not h.worker.done():
				await h.queue.join()
		if self._tasks:
			await asyncio.gather(*list(self._tasks), return_exceptions=True)

	async def aclose(self) -> None:
		"""Cancel workers and in-flight handler tasks."""
		pending: list[asyncio.Task] = list(self._tasks)
		for h in self.handles():
			if h.worker is not None:
				pending.append(h.worker)
				h.worker = None
			h.queue = None
		for task in pending:
			task.cancel()
		if pending:
			await asyncio.gather(*pending, return_exceptions=True)
		self._tasks.clear()
