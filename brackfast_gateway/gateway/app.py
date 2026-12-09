"""Start the gateway:

	brackfast-gateway                    # window, ws://127.0.0.1:4102/ (paper)
	brackfast-gateway --live             # config.cfg is a live account: needs --live (the same port, 4102)
	brackfast-gateway --headless         # no window (server, service)
	brackfast-gateway --simulate         # a simulated account: orders stay in the gateway, Alpaca gives the market data
	brackfast-gateway --broker ibkr      # Interactive Brokers: IB Gateway / TWS (started and logged in by the user)
	brackfast-gateway --config other.cfg # another account file than config.cfg

The account's credentials come from config.cfg in the gateway's folder (the project folder, or the
folder of the executable) when there is one there, else from the shared %APPDATA%/brackfastgw/config.cfg (always for
a gateway inside an app's folder, which all apps' gateways find), or from the file given with --config; the gateway
only reads it. Port, local-only and data feed come from the settings (the window's gear), the command line overrides
them.

An app (Brackfast Orders, Charts, Simulator) starts the gateway when none runs (``brackfast_gateway.autostart``), with
``--owner <its pid>``: the window starts minimized (unless it has to ask for the keys), and the gateway stops once that
app has exited and no client has been connected for 10 s. One gateway per port: a second one exits (the port's lock).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import shutil
import signal
import sys
import threading
from logging.handlers import RotatingFileHandler
from pathlib import Path

import msgspec

from .. import __version__, autostart
from ..alpaca import Alpaca, AlpacaConfig, Credentials, load_config
from ..protocol import PORT
from . import redact, settings as settings_mod, updates as updates_mod
from .barcache import BarCache
from .core import GatewayCore
from .sectors import Sectors
from .sim import Simulation

CONFIG_FILE = "config.cfg"
OLD_PROGRAM_FOLDER = "alpaca-gateway"        # the Alpaca Gateway's folder (up to 2026-11): its config.cfg is taken over
TEMPLATE = """\
; Brackfast Gateway: the Alpaca account. The gateway only reads this file, it never writes credentials.
; Left empty, key_id / secret_key are asked for at every start (and kept in memory only).
; Data feed, socket port and local-only connections are in the gateway's settings (the gear).
[alpaca]
environment = paper        ; paper | live (live also needs: brackfast-gateway --live)
key_id =
secret_key =
"""
REMOVED_SOURCES = ("yahoo",)                # data sources taken out (Yahoo 2026-11-30): their bar cache files are
                                            # deleted at start ("massive" stays: it comes back)
LOG_FORMAT ="%(asctime)s.%(msecs)03d | %(name)-18s | %(levelname)-7s | %(message)s"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
	p = argparse.ArgumentParser(prog="brackfast-gateway", description=f"Brackfast Gateway {__version__}")
	p.add_argument("--config", metavar="FILE", help=f"the account file (default: {CONFIG_FILE} in the gateway's folder; "
		"a file given here must exist)")
	p.add_argument("--live", action="store_true", help="required when the account file is a live account, refused for "
		"paper")
	p.add_argument("--host", help="interface to listen on (default from the settings: 127.0.0.1, this machine only)")
	p.add_argument("--port", type=int, help=f"default from the settings, else {PORT} (paper and live)")
	p.add_argument("--headless", action="store_true", help="no window")
	p.add_argument("--simulate", action="store_true", help="a simulated account: orders stay in the gateway and fill "
		"from Alpaca's quotes (also a setting)")
	p.add_argument("--broker", choices=sorted(settings_mod.SOURCES), help="the broker and its market data for this start "
		"(default from the settings: alpaca)")
	p.add_argument("--ib", metavar="HOST:PORT", help="IB Gateway / TWS for this start (default from the settings: "
		"127.0.0.1:4002)")
	p.add_argument("--client-id", type=int, help="the gateway's client id at IB for this start (default from the "
		"settings: 31)")
	p.add_argument("--owner", type=int, default=0, metavar="PID", help="started by an app: stop once that process has "
		"exited and no client is connected (the window starts minimized)")
	p.add_argument("--log", default="", help="log file (default: brackfastgw-<environment>.log)")
	return p.parse_args(argv)


def setup_logging(path: str) -> None:
	root = logging.getLogger()
	root.setLevel(logging.INFO)
	console = logging.StreamHandler()
	console.setFormatter(logging.Formatter("%(asctime)s %(name)-18s %(levelname)-7s %(message)s", "%H:%M:%S"))
	root.addHandler(console)
	file = RotatingFileHandler(path, maxBytes=20_000_000, backupCount=5, encoding="utf-8")
	file.setFormatter(logging.Formatter(LOG_FORMAT, "%Y-%m-%d %H:%M:%S"))
	root.addHandler(file)
	redact.install(console, file)                # no key, secret or full account number in the log
	logging.getLogger("aiohttp.access").setLevel(logging.WARNING)


def program_folder() -> Path:
	"""The gateway's folder: the executable's when built as one (Nuitka / PyInstaller), else the project's."""
	if getattr(sys, "frozen", False) or "__compiled__" in globals():
		return Path(sys.argv[0]).resolve().parent
	return Path(__file__).resolve().parents[2]


APP_PACKAGES = ("brackfast_orders", "brackfast_charts", "brackfast_simulator")


def inside_app(folder: Path | None = None) -> bool:
	"""The gateway sits in an app's folder (an app's archive brings it along): next to that app's package."""
	folder = folder or program_folder()
	return any((folder / name).is_dir() for name in APP_PACKAGES)


def shared_config_path() -> Path:
	"""The account file all gateways find: %APPDATA%/brackfastgw/config.cfg, next to the settings."""
	return autostart.folder() / CONFIG_FILE


def config_path(folder: Path | None = None, shared: Path | None = None) -> Path:
	"""config.cfg in the gateway's folder when there is one there (the gateway's own archive, as before), else the
	shared one; a gateway inside an app's folder always the shared one (each app brings its own gateway: the keys must
	be found by whichever starts)."""
	folder = folder or program_folder()
	shared = shared or shared_config_path()
	own = folder / CONFIG_FILE
	if not inside_app(folder) and own.is_file():
		return own
	return shared


class Launcher:
	"""Starts the gateway (its own event loop in a thread) once the credentials are there: from
	config.cfg at once, else from the window's login form (kept in memory only), which also picks
	paper or live. Port, local-only and data feed come from that environment's settings; --host /
	--port override them."""

	def __init__(self, config: AlpacaConfig, *, host: str | None, port: int | None, simulate: bool = False,
			source: str = "", ib: str | None = None, client_id: int | None = None,
			lock: autostart.InstanceLock | None = None, lock_port: int = 0) -> None:
		self.config = config
		self.lock, self.lock_port = lock, lock_port    # the instance lock on the port, moved along by a restart
		self.credentials: Credentials | None = None   # of the last start, for a restart (memory only, as the form's)
		self.settings: settings_mod.GatewaySettings | None = None    # the settings the running gateway started with
		self.restarting = False
		self.host_arg, self.port_arg, self.simulate_arg = host, port, simulate
		self.ib_arg, self.client_id_arg = ib, client_id
		self.source_arg = source                     # a data source for this start, whatever the setting says ("": the setting)
		self.environment = config.environment       # the one running (or to start)
		self.core: GatewayCore | None = None
		self.thread: threading.Thread | None = None
		self.error: BaseException | None = None       # why the last start failed
		self.was_ready = False

	def needs_login(self) -> bool:
		"""Alpaca's keys are needed and config.cfg has none: the window asks for them. (IB: the user logs in at IB
		Gateway / TWS, nothing to ask.)"""
		return self.config.credentials is None and self.source() == "alpaca"

	def source(self, environment: str | None = None) -> str:
		"""The broker of the next start: the command line's, else the environment's setting."""
		return data_source(environment or self.config.environment, self.source_arg)

	def start(self, credentials: Credentials | None = None, environment: str | None = None, source: str = "") -> None:
		self.environment = environment or self.config.environment
		self.credentials = credentials or self.config.credentials
		self.settings = settings_mod.load(self.environment)
		config = msgspec.structs.replace(self.config, environment=self.environment, credentials=self.credentials)
		self.core = core = make_core(config, self.host_arg, self.port_arg, self.simulate_arg, source or self.source_arg,
			ib=self.ib_arg, client_id=self.client_id_arg)
		self.error, self.was_ready = None, False

		def serve() -> None:
			try:
				asyncio.run(core.run())
			except BaseException as exc:
				self.error = exc
				logging.getLogger("brackfast_gateway").error("gateway stopped: %s", exc)

		self.thread = threading.Thread(target=serve, name="gateway", daemon=True)
		self.thread.start()

	def failed_start(self) -> bool:
		"""The gateway thread ended before it was ready: back to the login form (wrong keys, ...)."""
		if self.thread is None or self.thread.is_alive():
			return False
		if self.core is not None and self.core.status.state == "ready":
			self.was_ready = True
		return self.error is not None and not self.was_ready

	def reset(self) -> None:
		self.core = self.thread = None

	def port(self) -> int:
		"""The socket port of the next start: the command line's, else the environment's setting."""
		return self.port_arg or settings_mod.load(self.environment).port_for(self.environment)

	def restart(self) -> str:
		"""The running gateway stopped and started again with the settings saved meanwhile (``poll_restart`` starts it
		once it has stopped), same account, same credentials. "" or why not (the new port another gateway's)."""
		if self.core is None or self.restarting:
			return ""
		port = self.port()
		if self.lock is not None and port != self.lock_port:
			new = autostart.InstanceLock(port)
			kept: autostart.InstanceLock | None = new
			try:
				if not new.acquire():
					return f"a gateway already runs on port {port}"
			except OSError as exc:                   # no lock to be had: on without one, as at the start
				logging.getLogger("brackfast_gateway").warning("no instance lock on port %d (%s)", port, exc)
				kept = None
			self.lock.release()
			self.lock, self.lock_port = kept, port
		logging.getLogger("brackfast_gateway").info("restarting the gateway for the new settings")
		self.restarting = True
		self.core.request_stop()
		return ""

	def poll_restart(self) -> bool:
		"""Each frame of the window: the gateway stopped for a restart is started again. Alpaca without keys (the
		gateway ran on IB, nothing in config.cfg): to the login dialog instead. True while a restart is going on."""
		if not self.restarting:
			return False
		if self.thread is not None and self.thread.is_alive():
			return True
		self.restarting = False
		if self.credentials is None and self.source() == "alpaca":
			self.reset()
		else:
			self.start(self.credentials, self.environment)
		return True

	def stop(self) -> None:
		if self.core is not None:
			self.core.request_stop()
		if self.thread is not None:
			self.thread.join(timeout=10)


def data_source(environment: str, source: str = "") -> str:
	"""Where the market data comes from: ``source`` (the command line) or the environment's setting."""
	source = source or settings_mod.load(environment).data_source
	return source if source in settings_mod.SOURCES else "alpaca"


def parse_ib(text: str) -> tuple[str, int]:
	"""--ib HOST:PORT -> (host, port); ValueError when it is not one."""
	host, sep, port = text.strip().rpartition(":")
	if not sep or not host or not port.isdigit():
		raise ValueError(f"--ib {text!r}: HOST:PORT, as 127.0.0.1:4002")
	return host, int(port)


def make_core(config: AlpacaConfig, host: str | None, port: int | None, simulate: bool = False,
		source: str = "", *, ib: str | None = None, client_id: int | None = None) -> GatewayCore:
	"""The gateway for an account: host, port and data feed from its environment's settings, unless
	given on the command line. ``simulate`` (or the setting): a simulated account, kept next to the settings.
	``source``: the broker and data source for this start ("": the setting): "alpaca", or "ibkr" (Interactive
	Brokers through IB Gateway / TWS at ``ib`` HOST:PORT / ``client_id``, else the settings')."""
	log = logging.getLogger("brackfast_gateway")
	settings = settings_mod.load(config.environment)
	if data_source(config.environment, source) == "ibkr":
		return make_ib_core(config, settings, host, port, ib=ib, client_id=client_id)
	intervals = dict(quote_interval=max(10, settings.quote_interval_ms) / 1000,
		bar_interval=max(10, settings.bar_interval_ms) / 1000)
	# always there, for the window's Bar Cache tab (sizes, Clear); the setting decides whether history uses it
	cache = BarCache(settings_mod.bar_cache_folder(), max_mb=max(10, settings.bar_cache_mb), enabled=settings.bar_cache)
	for gone in REMOVED_SOURCES:                # their files would stay in the Bar Cache tab for good
		cache.remove(gone)
	allowed = settings.allowed() if host is None else None     # --host: as given, no exceptions
	host = host or settings.host
	port = port or settings.port_for(config.environment)
	if allowed:
		log.info("listening on %s: this computer and %s only", host, ", ".join(settings.exceptions))
	elif host not in ("127.0.0.1", "localhost", "::1"):
		log.warning("listening on %s: every computer that reaches port %d can trade this account", host, port)
	if config.credentials is not None:
		redact.credentials(config.credentials.key_id, config.credentials.secret_key)
	feed = settings.stock_feed or config.stock_feed
	log.info("bar cache %s: %s", "on" if cache.enabled else "off", cache.file(f"alpaca-{feed}"))
	simulation = None
	if simulate or settings.simulate:
		simulation = Simulation(file=settings_mod.simulation_file(config.environment), cash=settings.sim_cash,
			all_hours=settings.sim_all_hours)
		log.info("simulated account (%s): no order reaches Alpaca", simulation.file)
	log.info("brackfastgw %s, %s keys, %s data, ws://%s:%d/, quotes every %d ms, forming bars every %d ms",
		__version__, config.environment, feed, host, port, settings.quote_interval_ms, settings.bar_interval_ms)
	sectors = Sectors(settings_mod.sectors_file())     # the assets' sectors from SEC EDGAR, kept beside the settings
	return GatewayCore(Alpaca(config, stock_feed=feed), host=host, port=port, simulation=simulation, bar_cache=cache,
		sectors=sectors, allowed=allowed, **intervals)


def make_ib_core(config: AlpacaConfig, settings: settings_mod.GatewaySettings, host: str | None, port: int | None, *,
		ib: str | None = None, client_id: int | None = None) -> GatewayCore:
	"""The gateway on Interactive Brokers: IB Gateway / TWS (the user starts it and logs in there) for the account and
	the market data. The environment is the gateway's (paper, or live with --live): ibkrio refuses an account of the
	other kind. History kept in the bar cache's file "ib"; the earnings reports from SEC EDGAR as with Alpaca."""
	from . import ib as ib_mod
	log = logging.getLogger("brackfast_gateway")
	ib_host, ib_port = parse_ib(ib) if ib else (settings.ib_host.strip() or "127.0.0.1", settings.ib_port)
	cid = settings.ib_client_id if client_id is None else client_id
	cache = BarCache(settings_mod.bar_cache_folder(), max_mb=max(10, settings.bar_cache_mb), enabled=settings.bar_cache,
		clock=ib_mod.cache_clock, log=logging.getLogger("brackfast_gateway.barcache"))
	for gone in REMOVED_SOURCES:
		cache.remove(gone)
	allowed = settings.allowed() if host is None else None     # --host: as given, no exceptions
	host = host or settings.host
	port = port or settings.port_for(config.environment)
	if allowed:
		log.info("listening on %s: this computer and %s only", host, ", ".join(settings.exceptions))
	elif host not in ("127.0.0.1", "localhost", "::1"):
		log.warning("listening on %s: every computer that reaches port %d can trade this account", host, port)
	log.info("bar cache %s: %s", "on" if cache.enabled else "off", cache.file(ib_mod.CACHE_SOURCE))
	log.info("brackfastgw %s, Interactive Brokers (%s) at %s:%d as client id %d, ws://%s:%d/, quotes every %d ms",
		__version__, config.environment, ib_host, ib_port, cid, host, port, settings.quote_interval_ms)
	source = ib_mod.IBSource(ib_host, ib_port, cid, environment=config.environment)
	market = ib_mod.IBMarket(source, quote_interval=max(10, settings.quote_interval_ms) / 1000, cache=cache,
		sectors=Sectors(settings_mod.sectors_file()))
	return GatewayCore(market=market, broker=ib_mod.IBBroker(source), host=host, port=port, bar_cache=cache,
		allowed=allowed)


def main(argv: list[str] | None = None) -> int:
	args = parse_args(argv)
	if args.config:                              # another account file: it must be there (a typo starts nothing)
		given = Path(args.config).expanduser()
		cfg = given.resolve()
		if not cfg.is_file() and not given.is_absolute() and (program_folder() / given).is_file():
			cfg = (program_folder() / given).resolve()   # a name next to config.cfg (a shortcut's own start folder)
		if not cfg.is_file():
			print(f"brackfastgw: account file {cfg} not found", file=sys.stderr)
			return 2
	else:
		cfg = config_path()
	old_cfg = program_folder().with_name(OLD_PROGRAM_FOLDER) / CONFIG_FILE
	own_cfg = program_folder() / CONFIG_FILE
	if not args.config and not cfg.is_file() and old_cfg.is_file() and not inside_app():
		cfg = own_cfg                                # into the gateway's own folder, as before
		shutil.copy2(old_cfg, cfg)                   # unzipped next to the Alpaca Gateway: its account file
		print(f"brackfastgw: {CONFIG_FILE} copied from {old_cfg.parent}", file=sys.stderr)
	if not cfg.is_file():
		cfg.parent.mkdir(parents=True, exist_ok=True)
		cfg.write_text(TEMPLATE, encoding="utf-8")
		print(f"brackfastgw: {cfg} did not exist: a template was written. Credentials left empty there are asked "
			"for at start (and not stored).", file=sys.stderr)
	try:
		config = load_config(cfg, require_credentials=False)
	except ValueError as exc:
		print(f"brackfastgw: {exc}", file=sys.stderr)
		return 2
	if config.credentials is not None:           # the account is fixed by the file: --live must match it
		if config.is_live and not args.live:
			print(f"brackfastgw: {cfg} is a live account: start with --live to trade it", file=sys.stderr)
			return 2
		if args.live and not config.is_live:
			print(f"brackfastgw: --live given, but {cfg} is a {config.environment} account", file=sys.stderr)
			return 2
	elif args.live:
		config = msgspec.structs.replace(config, environment="live")    # the login form's default
	port = args.port or settings_mod.load(config.environment).port_for(config.environment)
	lock: autostart.InstanceLock | None = autostart.InstanceLock(port)
	try:
		locked = lock.acquire()
	except OSError as exc:                       # no lock to be had (a read-only folder): run without one
		print(f"brackfastgw: no instance lock ({exc})", file=sys.stderr)
		locked, lock = True, None
	if not locked:
		print(f"brackfastgw: a gateway already runs on port {port}", file=sys.stderr)
		return 2
	setup_logging(args.log or "brackfastgw.log")
	try:
		settings_mod.take_over_old_folder()
	except OSError as exc:                       # the defaults then; the old folder stays as it is
		logging.getLogger("brackfast_gateway").warning("the Alpaca Gateway's settings not taken over: %s", exc)
	logging.getLogger("brackfast_gateway").info("account file %s%s", cfg, "" if config.credentials else " (no credentials)")

	update_check = updates_mod.UpdateCheck()
	if settings_mod.load(config.environment).check_updates:
		update_check.start()                     # in the background; the window shows a newer one, headless logs it
	source = args.broker or ""
	if args.ib:
		try:
			parse_ib(args.ib)
		except ValueError as exc:
			print(f"brackfastgw: {exc}", file=sys.stderr)
			return 2
	if args.headless:
		if config.credentials is None and data_source(config.environment, source) == "alpaca":
			print(f"brackfastgw: no credentials in {cfg}: fill in key_id and secret_key (headless, nobody to ask)",
				file=sys.stderr)
			return 2
		core = make_core(config, args.host, args.port, args.simulate, source, ib=args.ib, client_id=args.client_id)
		if args.owner:
			watch_owner(args.owner, lambda: len(core.clients), core.request_stop)
		return _run_headless(core)

	try:
		from .window import GatewayWindow
	except ImportError:
		print("brackfastgw: the window needs imgui-bundle (pip install brackfast-gateway[ui]); or use --headless", file=sys.stderr)
		return 2
	launcher = Launcher(config, host=args.host, port=args.port, simulate=args.simulate, source=source, ib=args.ib,
		client_id=args.client_id, lock=lock, lock_port=port)
	login = launcher.needs_login()
	if not login:
		launcher.start()                         # else the window asks for them first
	window = GatewayWindow(launcher, update_check, minimized=bool(args.owner) and not login)
	if args.owner:
		def stop() -> None:
			if launcher.core is not None:
				launcher.core.request_stop()        # the window closes when the gateway has stopped
			else:
				window.exit_requested = True        # at the login dialog: nothing to stop
		watch_owner(args.owner, lambda: len(launcher.core.clients) if launcher.core is not None else 0, stop)
	window.run()
	launcher.stop()
	return 1 if launcher.error is not None and not launcher.was_ready else 0


def watch_owner(pid: int, clients, stop, *, watch: autostart.OwnerWatch | None = None,
		interval: float = 1.0) -> threading.Thread:
	"""``--owner``: a thread that calls ``stop`` once the app that started the gateway has exited and no client has
	been connected for a while (autostart.OwnerWatch); ``clients`` gives the number connected."""
	watch = watch or autostart.OwnerWatch(pid)
	log = logging.getLogger("brackfast_gateway")
	log.info("started by an app (pid %d): stopping once it has exited and no client is connected", pid)

	def run() -> None:
		while True:
			try:
				done = watch.check(clients())
			except Exception:                       # a client list changing meanwhile: the next round
				done = False
			if done:
				log.info("the app that started the gateway has exited and no client is connected: stopping")
				stop()
				return
			threading.Event().wait(interval)

	thread = threading.Thread(target=run, name="owner", daemon=True)
	thread.start()
	return thread


def _run_headless(core: GatewayCore) -> int:
	async def run() -> None:
		loop = asyncio.get_running_loop()
		for sig in (signal.SIGINT, signal.SIGTERM):
			try:
				loop.add_signal_handler(sig, core.request_stop)
			except (NotImplementedError, RuntimeError):
				pass                     # Windows: Ctrl+C raises KeyboardInterrupt instead
		await core.run()

	try:
		asyncio.run(run())
	except KeyboardInterrupt:
		pass
	except Exception as exc:
		logging.getLogger("brackfast_gateway").error("gateway stopped: %s", exc)
		return 1
	return 0


if __name__ == "__main__":
	sys.exit(main())
