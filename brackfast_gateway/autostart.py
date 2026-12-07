"""Starting the Brackfast Gateway from an app (Brackfast Orders, Charts, Simulator), and the gateway's own instance lock.

An app calls ``GatewayStarter.ensure()`` at its start: when nothing answers on the gateway's port and no gateway holds
that port's lock (one waiting at its login dialog does not listen yet), it starts one as a separate process: the same
Python, ``-m brackfast_gateway --port N --owner <the app's pid>``. The keys stay in the gateway; the app never sees
them. The gateway started so ends by itself once its owner has exited and no client has been connected for a while
(``OwnerWatch``, in the gateway), so another app still using it keeps it; the app's ``stop()`` at its end leaves a
serving gateway to that and ends only one that does not listen (its login never done). A gateway the user started (no ``--owner``) is never stopped by an app.

Standard library only: the apps import it without the gateway's own dependencies.
"""
from __future__ import annotations

import logging
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import IO, Any, Callable

log = logging.getLogger("brackfast_gateway.autostart")

LOCAL = ("127.0.0.1", "localhost", "::1", "")
RETRY_AFTER = 5.0                  # the connection down this long: ensure() again
RETRY_EVERY = 30.0                 # ... at most this often
STOP_WAIT = 10.0                   # stop(): a gateway ended (not listening) is waited for this long
OWNER_CHECK = 2.0                  # OwnerWatch: whether the owner is alive, this often
OWNER_IDLE = 10.0                  # ... the owner gone and no client this long: the gateway stops


def folder() -> Path:
	"""The gateway's folder for its own files (settings, bar cache, the instance locks): %APPDATA%\\brackfastgw."""
	if sys.platform == "win32":
		base = Path(os.environ.get("APPDATA") or Path.home() / "AppData" / "Roaming")
	elif sys.platform == "darwin":
		base = Path.home() / "Library" / "Application Support"
	else:
		base = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
	return base / "brackfastgw"


def lock_path(port: int, base: Path | None = None) -> Path:
	return (base or folder()) / f"gateway-{port}.lock"


def _try_lock(f: IO[Any]) -> bool:
	try:
		if sys.platform == "win32":
			import msvcrt
			f.seek(0)
			msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
		else:
			import fcntl
			fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
		return True
	except OSError:
		return False


def _unlock(f: IO[Any]) -> None:
	try:
		if sys.platform == "win32":
			import msvcrt
			f.seek(0)
			msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
		else:
			import fcntl
			fcntl.flock(f.fileno(), fcntl.LOCK_UN)
	except OSError:
		pass


class InstanceLock:
	"""A gateway's lock on its port: held while it runs (from before its login dialog), released by the system when
	the process ends, however it ends. ``acquire`` False: another gateway has it."""

	def __init__(self, port: int, base: Path | None = None) -> None:
		self.path = lock_path(port, base)
		self._file: IO[Any] | None = None

	def acquire(self) -> bool:
		self.path.parent.mkdir(parents=True, exist_ok=True)
		f = open(self.path, "a+")
		if not _try_lock(f):
			f.close()
			return False
		f.seek(0)
		f.truncate()
		f.write(str(os.getpid()))
		f.flush()
		self._file = f
		return True

	def release(self) -> None:
		if self._file is not None:
			_unlock(self._file)
			self._file.close()
			self._file = None


def held(port: int, base: Path | None = None) -> bool:
	"""Whether a gateway holds the port's lock (running, or at its login dialog)."""
	path = lock_path(port, base)
	if not path.is_file():
		return False
	try:
		f = open(path, "a+")
	except OSError:
		return False
	try:
		if _try_lock(f):
			_unlock(f)
			return False
		return True
	finally:
		f.close()


def answers(host: str, port: int, timeout: float = 0.5) -> bool:
	"""Whether something accepts connections on the port."""
	try:
		with socket.create_connection((host or "127.0.0.1", port), timeout=timeout):
			return True
	except OSError:
		return False


def alive(pid: int) -> bool:
	"""Whether a process with this id runs."""
	if pid <= 0:
		return False
	if sys.platform == "win32":
		import ctypes
		from ctypes import wintypes
		kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
		kernel32.OpenProcess.restype = wintypes.HANDLE
		kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
		kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
		kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
		handle = kernel32.OpenProcess(0x1000, False, pid)        # PROCESS_QUERY_LIMITED_INFORMATION
		if not handle:
			return ctypes.get_last_error() == 5                   # access denied: it exists
		try:
			code = wintypes.DWORD()
			if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
				return False
			return code.value == 259                              # STILL_ACTIVE
		finally:
			kernel32.CloseHandle(handle)
	try:
		os.kill(pid, 0)
	except ProcessLookupError:
		return False
	except PermissionError:
		return True
	return True


def package_root() -> Path:
	"""The folder holding ``brackfast_gateway/``: the gateway's project, or an app's folder with the gateway inside."""
	return Path(__file__).resolve().parents[1]


def python_for_gateway() -> str:
	"""The app's own Python; on Windows its pythonw.exe (no console window) when there is one."""
	exe = Path(sys.executable)
	if sys.platform == "win32" and exe.name.lower() == "python.exe":
		w = exe.with_name("pythonw.exe")
		if w.is_file():
			return str(w)
	return str(exe)


class GatewayStarter:
	"""An app's side: starts a gateway when none is there, and only that one is the app's (``started``)."""

	def __init__(self, host: str, port: int, client: str = "", *, base: Path | None = None,
			command: list[str] | None = None, clock: Callable[[], float] = time.monotonic) -> None:
		self.host, self.port, self.client = host or "127.0.0.1", port, client
		self.base = base                              # the lock files' folder (tests)
		self.command = command                        # instead of the gateway (tests)
		self.clock = clock
		self.started: subprocess.Popen | None = None
		self._down_since: float | None = None
		self._last_try = float("-inf")

	@property
	def local(self) -> bool:
		return self.host in LOCAL

	def running(self) -> bool:
		return answers(self.host, self.port) or held(self.port, self.base)

	def ensure(self) -> bool:
		"""Start a gateway if none answers or holds the port's lock. True when one was started now."""
		self._last_try = self.clock()
		if not self.local or self.running():
			return False
		if self.started is not None and self.started.poll() is None:
			return False                              # ours is still starting
		cmd = self.command or [python_for_gateway(), "-m", "brackfast_gateway"]
		cmd = [*cmd, "--port", str(self.port), "--owner", str(os.getpid())]
		flags = 0
		if sys.platform == "win32":
			flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
		try:
			self.started = subprocess.Popen(cmd, cwd=package_root(), stdin=subprocess.DEVNULL,
				stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=flags,
				start_new_session=sys.platform != "win32")
		except OSError as exc:
			log.warning("could not start the Brackfast Gateway (%s): %s", " ".join(cmd), exc)
			return False
		log.info("no gateway on port %d: started the Brackfast Gateway (pid %d)", self.port, self.started.pid)
		return True

	def connection(self, connected: bool) -> None:
		"""The app's connection state: down for RETRY_AFTER seconds -> ensure() again (at most every RETRY_EVERY)."""
		now = self.clock()
		if connected:
			self._down_since = None
			return
		if self._down_since is None:
			self._down_since = now
		if now - self._down_since >= RETRY_AFTER and now - self._last_try >= RETRY_EVERY:
			self.ensure()

	def stop(self) -> None:
		"""The app ends: only a gateway it started is its business. One that serves ends by itself once this app has
		exited and no client is left (OwnerWatch, in the gateway: nothing to wait for here, the app is still alive);
		one not listening (its login never done) serves nobody and is ended now."""
		p, self.started = self.started, None
		if p is None or p.poll() is not None:
			return
		if answers(self.host, self.port, 0.2):
			log.info("the gateway (pid %d) stays until its clients are gone", p.pid)
			return
		p.terminate()
		try:
			p.wait(timeout=STOP_WAIT)
		except subprocess.TimeoutExpired:
			log.warning("the gateway (pid %d) did not end", p.pid)


class OwnerWatch:
	"""The gateway's side of ``--owner PID``: done once the owner has exited and no client has been connected for
	OWNER_IDLE seconds. ``check`` is called with the number of connected clients, as often as convenient."""

	def __init__(self, pid: int, *, idle: float = OWNER_IDLE, every: float = OWNER_CHECK,
			alive: Callable[[int], bool] = alive, clock: Callable[[], float] = time.monotonic) -> None:
		self.pid, self.idle, self.every = pid, idle, every
		self._alive, self.clock = alive, clock
		self.owner_gone = False
		self._checked = float("-inf")
		self._idle_since: float | None = None

	def check(self, clients: int) -> bool:
		now = self.clock()
		if not self.owner_gone and now - self._checked >= self.every:
			self._checked = now
			if not self._alive(self.pid):
				self.owner_gone = True
				log.info("the app that started the gateway (pid %d) has exited", self.pid)
		if clients or not self.owner_gone:
			self._idle_since = None
			return False
		if self._idle_since is None:
			self._idle_since = now
		return now - self._idle_since >= self.idle
