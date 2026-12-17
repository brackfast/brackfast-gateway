# Brackfast Gateway

> **Read-only mirror.** This GitHub repository mirrors the Brackfast Gateway's own repository. Pull requests and
> issues are not handled here: send bugs, questions and patches through the
> [feedback form](https://brackfast.io/#feedback).

A local gateway between trading applications and their brokers and market data, formerly the Alpaca Gateway.
Apps connect to the gateway and speak one protocol ([PROTOCOL.md](PROTOCOL.md)); the gateway talks to the source:

- [Alpaca](https://alpaca.markets): the one process that holds your API keys and talks to Alpaca's Trading and
  Market Data APIs.
- [Interactive Brokers](https://www.interactivebrokers.com), through IB Gateway or TWS (you start it and log in
  there): the one IB client of your apps, so every app sees and changes the same orders.
- A simulated account in the gateway, on Alpaca's prices.

The Brackfast apps (Orders, Charts, the Simulator) bring the gateway along and start it themselves when none runs.

Status: early, paper accounts only so far.

## The gateway

```bash
uv sync --extra ui
uv run brackfast-gateway                 # window; clients connect to ws://127.0.0.1:4102/ (paper)
uv run brackfast-gateway --live          # config.cfg is a live account: confirm with --live (also on 4102)
uv run brackfast-gateway --headless      # no window: config.cfg must hold the credentials
uv run brackfast-gateway --config other.cfg   # another account file (it must exist)
uv run brackfast-gateway --simulate      # a simulated account: Alpaca gives the market data only
uv run brackfast-gateway --broker ibkr   # Interactive Brokers through IB Gateway / TWS (127.0.0.1:4002, paper)
uv run brackfast-gateway --broker ibkr --ib 127.0.0.1:7497 --client-id 31   # TWS paper, another host / port / id
```

On Windows `.\brackfast-gateway.cmd` (`.\brack` + Tab) does the same as `uv run brackfast-gateway`, with the same
options.

### Simulated account

With `--simulate` (or Settings, Simulation tab, "Simulated account") no order reaches Alpaca: orders stay in the gateway
and fill from Alpaca's quotes (`brackfast_gateway/gateway/sim.py`). Clients see a paper account (`welcome`:
broker `simulated`, account `SIMULATED`) and use the same commands.

- A buy fills at the ask, a sell at the bid; whole orders, no partial fills, no queue.
- Limit orders fill at their limit once the quote reaches it, stops at the quote once it passes them.
- Regular hours only (09:30 to 16:00 New York; limit orders with extended hours 04:00 to 20:00), unless
  "Fill outside regular hours" is set: then whenever there is a quote, also a closed market's last price.
- Brackets, OCOs, replace, cancel, close position and flatten work as at Alpaca; an OCO needs the
  position's shares.
- No margin rules, fees or buying power check. The account (cash, positions, working orders) is kept
  in `simulated-account-<environment>.json` next to the settings; Settings has a reset.

### Interactive Brokers

With Broker "Interactive Brokers" (Settings, Gateway tab; `--broker ibkr` for one start) the gateway connects to IB
Gateway or TWS (`brackfast_gateway/gateway/ib.py`, through `brackfast_gateway/ibkrio/`, an asyncio client of the TWS
API socket protocol). You start IB Gateway / TWS, log in there and enable its API; the gateway needs no keys.

- Host, port and client id are settings (127.0.0.1, 4002, 31). IB Gateway: 4002 paper, 4001 live; TWS: 7497 paper,
  7496 live. IB lets only the client id that placed an order change it: keep the gateway's id, and give other
  programs connected to IB other ids. 31 is the id Brackfast Orders used before the gateway took IB over, so orders
  placed then stay changeable.
- A paper gateway refuses a live login and the other way round (DU... accounts are paper).
- The gateway's ids travel as IB's order reference, a bracket's legs as `<id>.tp` / `<id>.sl`. Orders of other
  clients and of TWS are shown with their reference (else IB's permanent id) as `external`.
- History through the bar cache (`ib.sqlite`), daily bars of the regular session; live quotes and bars (IB's
  5-second real-time bars); the symbol search (about one IB search a second, the newest query wins); news where the
  account has IB news providers; earnings reports from SEC EDGAR, as with Alpaca. IB's market scanners (50 symbols each,
  `gateway/ib_screener.py`) for Charts' screens; no list of assets or snapshots of the whole market: a screen over
  the whole market needs Alpaca.
- Market data type "delayed": live where the account has a subscription, else 15 minutes late.
- `tools/ib_data_test.py --port 4002` checks what the account's market data subscriptions give the API (paper only).

### Bar cache

Historical bars are kept on disk (`brackfast_gateway/gateway/barcache.py`; Settings, "Keep historical bars on disk"),
so a history request asks Alpaca only for what is missing:

- One SQLite file per data source in `bar-cache/` next to the settings: `alpaca-iex.sqlite`,
  `alpaca-sip.sqlite`, `ib.sqlite`, ... Their bars differ, and one source's file can be cleared or deleted alone.
- Per symbol and timeframe it keeps the bars and the time ranges asked completely, so a night or a
  weekend without bars is not asked for again.
- Only bars complete for 15 minutes are kept; the newest part of a request always comes from Alpaca.
- Alpaca's bars are split adjusted: each request to Alpaca also asks for the newest cached bar again,
  and when its prices changed (a split), the symbol's cache is dropped.
- A file above the size in the settings (500 MB) loses what was used longest ago at the next start.
- The window's Cache tab lists the sources' files with their sizes, each with Clear; below them
  what was read from SEC EDGAR (sectors, earnings reports; `sectors.py`) and the asset kinds from Nasdaq Trader
  (in memory). Last the total on disk and Clear All (the bars and SEC EDGAR's).

The gateway is built in two halves for this: the market data (`market.py` for Alpaca, `ib.IBMarket`) and the broker
(`broker.py`: `AlpacaBroker`, `ib.IBBroker`, or `sim.SimBroker`, which knows nothing of Alpaca).

The account comes from `config.cfg` in the gateway's folder (the project folder, or the folder of
the executable) when there is one, else from the shared `%APPDATA%\brackfastgw\config.cfg` beside the settings,
where the template is written when neither exists. A gateway inside an app's folder (next to `brackfast_orders/`,
...) always uses the shared file. The gateway only reads it and never writes credentials. `--config FILE` takes another file instead (a relative
name: in the current folder, else in the gateway's folder); it must exist, no template is written for it.

If `key_id` / `secret_key` are empty, the window asks for them at start. Credentials entered there
are kept in memory for that run only.

### Started by an app

`brackfast_gateway/autostart.py` (standard library only) is what the Brackfast apps use: `GatewayStarter.ensure()`
starts `python -m brackfast_gateway --port N --owner <pid>` when nothing answers on the port and no gateway holds
the port's lock (`%APPDATA%\brackfastgw\gateway-<port>.lock`, taken by every gateway at start, so one waiting at its
login dialog counts too; a second gateway on a port exits with code 2). With `--owner` the window starts minimized
(unless it must ask for the keys), and the gateway stops once that process has exited and no client has been
connected for 10 s (`OwnerWatch`). A gateway started without `--owner` is never stopped by an app.

What the gateway does:

- **Orders:** brackets and single orders, replace, cancel, close a position, flatten all. Every
  command is checked before it is sent to Alpaca.
- **Tracking:** it follows the account's orders, including those placed elsewhere (Alpaca's web
  site, TradingView). A replaced order keeps its id for the clients, and held bracket legs that
  were moved are found by polling.
- **Account and positions:** pushed to the clients whenever they change.
- **Market data:** historical bars, live 1-minute bars (forming and complete) and quotes, so the
  clients need no Alpaca keys.

The protocol (msgpack over a websocket) is described in [PROTOCOL.md](PROTOCOL.md).

The window's settings (the gear) hold the data feed, the socket port and "Allow local connections
only" (on by default: 127.0.0.1). They are saved per environment in `%APPDATA%\brackfastgw\settings.json`
and apply after a restart. `--port` and `--host` override them. Under local-only, "Exceptions" lists IP
addresses (or networks, `192.168.1.0/24`) of other computers that are accepted too: the gateway then listens on
0.0.0.0 and answers any other address with 403 (`--host` given: no exceptions).

Without local-only, any computer that reaches the port can trade the account: use it only in a
network you trust.

## brackfast_gateway.alpaca

An asyncio client for US stocks, built on aiohttp and msgspec:

- Trading API: account, clock / calendar, assets, orders (market, limit, stop, stop limit,
  bracket), replace, cancel, positions, close positions
- Market Data API: historical bars / trades / quotes (pages merged), latest trades / quotes /
  bars, snapshots
- Streams: stock data (trades, quotes, bars, daily / updated bars, statuses, LULD) and the
  account's trade updates; authentication, reconnects and resubscribing are handled for you

```python
import asyncio
from brackfast_gateway.alpaca import Alpaca, Bar, OrderRequest, TradeUpdate

async def main():
	async with Alpaca("config.cfg") as alpaca:
		print(await alpaca.trading.get_account())

		alpaca.stocks.on(Bar, lambda bar: print(bar), symbols=["AAPL"])
		alpaca.orders.on_trade_update(lambda u: print(u.event, u.order.symbol))
		await alpaca.stocks.start()
		await alpaca.orders.start()

		order = await alpaca.trading.submit_order(OrderRequest.bracket(
			"AAPL", "buy", 1, limit_price=150, take_profit=160, stop_loss=145))
		await asyncio.sleep(60)

asyncio.run(main())
```

Plain functions passed as handlers run inline as messages are decoded. Async handlers get
their messages one at a time, in the order they arrived.

### Configuration

`Alpaca("config.cfg")` reads one account's file. `*.cfg` files are git-ignored.

```ini
[alpaca]
environment = paper        ; paper | live
key_id = PK...
secret_key = ...
stock_feed = iex           ; optional: iex (free) | sip (paid) | delayed_sip
```

## Development

```bash
uv sync
uv run pytest              # offline: a local fake Alpaca server, a fake ibkrio for IB
uv run python examples/demo.py config.cfg
```

## License

MIT
