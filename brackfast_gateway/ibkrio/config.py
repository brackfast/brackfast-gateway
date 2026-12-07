"""Connection settings from a config file, one file per account.

The gateway (IB Gateway or TWS) does the login, so the file holds no secrets::

	[ibkr]
	environment = paper        ; optional: paper | live, checked against the gateway's accounts; left out:
	                           ;   whatever account the gateway is logged in to (IBKR.environment tells which)
	host = 127.0.0.1           ; optional, default 127.0.0.1
	port = 4002                ; optional, default 4002 paper / 4001 live (IB Gateway; TWS: 7497 / 7496);
	                           ;   without environment 4002
	client_id = 1              ; optional, default 1; unique per connection. 0 also sees orders placed in TWS
	account =                  ; optional, default: the first managed account
	market_data_type = live    ; optional: live | frozen | delayed | delayed_frozen
	timeout = 10               ; optional, seconds per request

Paper account codes start with "D" (DU..., DF...), live ones with "U" / "F" / "I".
With an environment set, ibkrio refuses to connect when it does not match the gateway's accounts,
so a file can't silently point at the wrong account. Without it, the login decides.
"""
from __future__ import annotations

import configparser
import os
from pathlib import Path

import msgspec

ENVIRONMENTS = ("paper", "live")
DEFAULT_PORTS = {"paper": 4002, "live": 4001}
MARKET_DATA_TYPES = {"live": 1, "frozen": 2, "delayed": 3, "delayed_frozen": 4}


class IBKRConfig(msgspec.Struct, kw_only=True):
	path: Path
	environment: str | None = None          # None: as the gateway's login (IBKR.environment)
	host: str = "127.0.0.1"
	port: int = 4002
	client_id: int = 1
	account: str | None = None
	market_data_type: int = 1
	timeout: float = 10.0


def is_paper_account(code: str) -> bool:
	return code.upper().startswith("D")


def mask_account(code: str) -> str:
	"""An account number for the log, shortened (DU1234567 -> DU…567): logs are passed on."""
	code = (code or "").strip()
	return f"{code[:2]}…{code[-3:]}" if len(code) > 6 else ("…" if code else "")


def _value(section: configparser.SectionProxy, key: str) -> str | None:
	value = section.get(key, "").strip()
	if not value or value.startswith("<"):  # empty or still a placeholder
		return None
	return value


def load_config(path: str | os.PathLike) -> IBKRConfig:
	"""Read one account's config file (relative paths are relative to the working directory)."""
	cfg_path = Path(path).expanduser()
	if not cfg_path.is_file():
		raise FileNotFoundError(f"IBKR config not found: {cfg_path.resolve()}")

	parser = configparser.ConfigParser(inline_comment_prefixes=(";", "#"))
	parser.read(cfg_path, encoding="utf-8")
	if not parser.has_section("ibkr"):
		raise ValueError(f"{cfg_path}: missing section [ibkr]")
	section = parser["ibkr"]

	env = section.get("environment", "").strip().lower() or None
	if env is not None and env not in ENVIRONMENTS:
		raise ValueError(f"{cfg_path}: 'environment' must be one of {', '.join(ENVIRONMENTS)} (got {env!r})")

	mdt = section.get("market_data_type", "live").strip().lower()
	if mdt not in MARKET_DATA_TYPES:
		raise ValueError(f"{cfg_path}: 'market_data_type' must be one of {', '.join(MARKET_DATA_TYPES)} (got {mdt!r})")

	account = _value(section, "account")
	if account and env is not None and is_paper_account(account) != (env == "paper"):
		raise ValueError(f"{cfg_path}: account {account} is not a {env} account")

	return IBKRConfig(
		path=cfg_path,
		environment=env,
		host=_value(section, "host") or "127.0.0.1",
		port=int(_value(section, "port") or DEFAULT_PORTS[env or "paper"]),
		client_id=int(_value(section, "client_id") or 1),
		account=account,
		market_data_type=MARKET_DATA_TYPES[mdt],
		timeout=float(_value(section, "timeout") or 10),
	)
