"""Starting the gateway from an app (autostart.py) and the gateway's own side: the port's lock, --owner, config.cfg."""
import os
import socket
import subprocess
import sys
import threading
import time

from brackfast_gateway import autostart
from brackfast_gateway.gateway import app


def test_lock_is_held_while_a_gateway_has_it(tmp_path):
	assert not autostart.held(4999, tmp_path)
	lock = autostart.InstanceLock(4999, tmp_path)
	assert lock.acquire()
	assert autostart.held(4999, tmp_path)
	assert not autostart.InstanceLock(4999, tmp_path).acquire()      # a second gateway on that port
	assert autostart.InstanceLock(5000, tmp_path).acquire()          # another port: its own lock
	lock.release()
	assert not autostart.held(4999, tmp_path)


def test_lock_released_when_the_process_ends(tmp_path):
	code = ("import sys, time; from pathlib import Path; from brackfast_gateway import autostart; "
		"l = autostart.InstanceLock(4998, Path(sys.argv[1])); assert l.acquire(); print('ok', flush=True); time.sleep(30)")
	p = subprocess.Popen([sys.executable, "-c", code, str(tmp_path)], stdout=subprocess.PIPE, text=True)
	try:
		assert p.stdout.readline().strip() == "ok"
		assert autostart.held(4998, tmp_path)
	finally:
		p.kill()
		p.wait()
	for _ in range(60):                                             # Windows lets it go a moment after the process
		if not autostart.held(4998, tmp_path):
			break
		time.sleep(0.05)
	assert not autostart.held(4998, tmp_path)                       # killed: the system let it go


def test_answers():
	server = socket.socket()
	server.bind(("127.0.0.1", 0))
	server.listen()
	port = server.getsockname()[1]
	try:
		assert autostart.answers("127.0.0.1", port)
	finally:
		server.close()
	assert not autostart.answers("127.0.0.1", port)


def test_alive():
	assert autostart.alive(os.getpid())
	p = subprocess.Popen([sys.executable, "-c", "pass"])
	p.wait()
	assert not autostart.alive(p.pid)
	assert not autostart.alive(0)


def _free_port() -> int:
	with socket.socket() as s:
		s.bind(("127.0.0.1", 0))
		return s.getsockname()[1]


def test_ensure_starts_one_only_when_none_is_there(tmp_path):
	port = _free_port()
	marker = tmp_path / "args.txt"
	# a stand-in gateway: takes the port's lock as the gateway does, writes its arguments, waits
	code = ("import sys, time; from pathlib import Path; from brackfast_gateway import autostart; "
		f"l = autostart.InstanceLock({port}, Path(sys.argv[1])); l.acquire(); "
		"Path(sys.argv[2]).write_text(' '.join(sys.argv[3:])); time.sleep(30)")
	starter = autostart.GatewayStarter("127.0.0.1", port, base=tmp_path,
		command=[sys.executable, "-c", code, str(tmp_path), str(marker)])
	try:
		assert starter.ensure()
		for _ in range(100):
			if marker.exists() and autostart.held(port, tmp_path):
				break
			time.sleep(0.05)
		assert marker.read_text() == f"--port {port} --owner {os.getpid()}"
		other = autostart.GatewayStarter("127.0.0.1", port, base=tmp_path, command=[sys.executable, "-c", "pass"])
		assert not other.ensure() and other.started is None          # held: the second app starts none
		other.stop()                                                  # not its gateway: nothing happens
		assert starter.started.poll() is None
	finally:
		starter.stop()                                                # not listening: ended
	assert starter.started is None


def test_ensure_leaves_a_running_or_remote_gateway(tmp_path):
	server = socket.socket()
	server.bind(("127.0.0.1", 0))
	server.listen()
	port = server.getsockname()[1]
	try:
		s = autostart.GatewayStarter("127.0.0.1", port, base=tmp_path, command=[sys.executable, "-c", "pass"])
		assert not s.ensure() and s.started is None                   # one answers (the user's own)
	finally:
		server.close()
	remote = autostart.GatewayStarter("192.0.2.1", port, base=tmp_path, command=[sys.executable, "-c", "pass"])
	assert not remote.ensure()                                        # not this machine: not ours to start


def test_connection_down_tries_again_now_and_then():
	now = [0.0]
	s = autostart.GatewayStarter("127.0.0.1", 1, clock=lambda: now[0])
	calls = []
	s.ensure = lambda: calls.append(now[0]) or s.__setattr__("_last_try", now[0])
	s.connection(False)
	now[0] = 4.0
	s.connection(False)
	assert calls == []                                                # not down long enough
	now[0] = 6.0
	s.connection(False)
	assert calls == [6.0]
	now[0] = 20.0
	s.connection(False)
	assert calls == [6.0]                                             # at most every 30 s
	now[0] = 37.0
	s.connection(False)
	assert calls == [6.0, 37.0]
	s.connection(True)
	now[0] = 80.0
	s.connection(False)
	assert calls == [6.0, 37.0]                                       # down anew: the wait starts over


def test_owner_watch():
	now = [0.0]
	owner = [True]
	w = autostart.OwnerWatch(123, idle=10, every=2, alive=lambda pid: owner[0], clock=lambda: now[0])
	assert not w.check(0)
	owner[0] = False
	now[0] = 1.0
	assert not w.check(0) and not w.owner_gone                       # looked at every 2 s only
	now[0] = 2.0
	assert not w.check(1) and w.owner_gone                           # gone, but a client (Charts) is connected
	now[0] = 30.0
	assert not w.check(0)                                            # the last client left: the idle time starts
	now[0] = 39.0
	assert not w.check(0)
	now[0] = 40.0
	assert w.check(0)


def test_watch_owner_stops(tmp_path):
	stopped = threading.Event()
	w = autostart.OwnerWatch(1, idle=0, every=0, alive=lambda pid: False)
	app.watch_owner(1, lambda: 0, stopped.set, watch=w, interval=0.01)
	assert stopped.wait(2)


def test_config_path(tmp_path):
	shared = tmp_path / "appdata" / "config.cfg"
	own = tmp_path / "gw"
	own.mkdir()
	assert app.config_path(own, shared) == shared                     # none in the gateway's folder: the shared one
	(own / "config.cfg").write_text("[alpaca]\n")
	assert app.config_path(own, shared) == own / "config.cfg"        # the gateway's own archive, as before
	(own / "brackfast_orders").mkdir()
	assert app.config_path(own, shared) == shared                     # inside an app's folder: always the shared one


def test_a_second_gateway_on_the_port_exits(tmp_path, capsys, monkeypatch, _own_folder):
	cfg = tmp_path / "paper.cfg"
	cfg.write_text("[alpaca]\nenvironment = paper\nkey_id = K\nsecret_key = S\n", encoding="utf-8")
	monkeypatch.chdir(tmp_path)
	lock = autostart.InstanceLock(4777)
	assert lock.acquire()
	try:
		assert app.main(["--config", str(cfg), "--headless", "--port", "4777"]) == 2
	finally:
		lock.release()
	assert "already runs on port 4777" in capsys.readouterr().err
