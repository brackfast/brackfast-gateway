# Brackfast Gateway protocol, version 3

Apps talk to the gateway over a websocket: `ws://127.0.0.1:4102/` by default, for a paper and a live
account alike. The protocol does
not depend on the broker, so an app written for it works with any gateway that speaks it.

## Encoding

- Every message is a binary websocket frame holding one [msgpack](https://msgpack.org) map.
- The key `msg` names the kind of message, e.g. `{"msg": "cancel_order", "id": "b1"}`.
- Optional fields at their default value may be left out, in both directions. Unknown keys must
  be ignored.
- Times are msgpack timestamps (extension type -1), always UTC.
- Prices and quantities are floats. Symbols are upper case (the gateway converts them).
- The Python definitions are in [`brackfast_gateway/protocol.py`](brackfast_gateway/protocol.py).

## Connection

1. The client sends `hello` as its first message, within 5 seconds.
2. The gateway answers `welcome`, followed by the current state: `status`, `account`, one
   `position` per open position, and every working `order` (plus the orders that finished
   today).
3. From then on the gateway sends every change. Commands can be sent at any time.
4. A client that connected while the gateway was still waiting for its broker (IB Gateway / TWS not running: its
   `welcome` comes after 15 s, with `status` `starting`, no account and not all features) gets the whole of step 2
   again once the broker is connected (since 2026-12-22). A client takes a second `welcome` as the first: the
   account and the features anew, its orders and positions sent again, its history asked again.

The gateway closes the connection with code 1008 if `hello` is missing or the protocol version is
not supported. By default it accepts connections from the local machine only.

Version 2 added `stop_price` to `submit_bracket`. A version 1 gateway would ignore it and enter at
market, so the version changed. Version 3 added `submit_oco`.

## Client to gateway

| msg | Fields | Effect |
|---|---|---|
| `hello` | `protocol` (3), `client` (name) | Opens the session. |
| `submit_bracket` | `id`, `symbol`, `side`, `qty`, `take_profit`, `stop_loss`, `limit_price`?, `stop_price`?, `stop_loss_limit`?, `tif` (`gtc`) | An entry with a take profit leg and a stop loss leg: market (no price), limit (`limit_price`), stop (`stop_price`) or stop limit (both). The legs get the ids `<id>.tp` and `<id>.sl`. |
| `submit_oco` | `id`, `symbol`, `side`, `qty`, `take_profit`, `stop_loss`, `stop_loss_limit`?, `tif` (`gtc`) | Exits of an open position, one cancels the other: a take profit (limit) with the id `id` and a stop loss with `<id>.sl`, whose `parent_id` is `id`. `side` is the exits' side (`sell` for a long position). |
| `submit_order` | `id`, `symbol`, `side`, `qty`, `type`, `limit_price`?, `stop_price`?, `tif` (`day`), `extended_hours` | A single order of type `market`, `limit`, `stop` or `stop_limit`. `extended_hours`: it may also trade outside 9:30 - 16:00 New York; which types and tifs depends on the broker (`EXTENDED_HOURS` in protocol.py: Alpaca limit with `day`; IB limit and stop limit with `day` or `gtc`), else refused. |
| `replace_order` | `id`, `limit_price`?, `stop_price`?, `qty`? | Changes a working order. The order keeps its `id`. |
| `cancel_order` | `id` | Cancels an order. Cancelling an entry cancels its legs; cancelling either order of an OCO cancels both. |
| `cancel_all` | `symbol` (`""` = all) | Cancels the working orders. |
| `close_position` | `symbol` | Cancels the symbol's orders, then closes the position at market. |
| `flatten_all` | | Cancels all orders and closes all positions. |
| `get_bars` | `request_id`, `symbol`, `timeframe`, `start`?, `end`?, `limit` (1000) | Historical bars, answered with `bars`. |
| `get_assets` | `request_id` | The data source's symbols (US stocks and ETFs that trade), answered with `assets`. Only when `welcome.features` has `assets`. |
| `search_symbols` | `request_id`, `query`, `limit` (10) | The symbols matching what is typed into a symbol box (the start of a symbol, or a word of the name; from two characters also inside a name), best first, answered with `symbols`. Only when `welcome.features` has `symbol_search`. A source that limits searches (IB: about one a second) answers the newest of the queries sent meanwhile; the others get no answer. |
| `get_bars_many` | `request_id`, `symbols` (200 at most), `timeframe`, `start`, `end` (null = now) | Many symbols' bars at once, every bar from `start` to `end`, answered with `bars_many` (by symbol; a symbol without bars left out; `text` when it failed). When `welcome.features` has `bars_many`. |
| `get_snapshots` | `request_id`, `symbols` (`[]` = the whole market) | Many symbols' numbers of the day, answered with `snapshots`. With symbols when `welcome.features` has `snapshots`, without when it has `market_snapshot`. |
| `get_scan` | `request_id`, `code`, `filters` (`{}`), `rows` (50) | A market scan on the broker's own servers, answered with `scan`: the US stocks it found, best first, `rows` at most (50 at most). `code` is IB's scan code (`TOP_PERC_GAIN`, `TOP_PERC_LOSE`, `HOT_BY_VOLUME`, `MOST_ACTIVE`, `HIGH_OPEN_GAP`, `HIGH_VS_52W_HL`, ...; IB refuses an unknown one), `filters` IB's filter tags with their values: `priceAbove`, `priceBelow`, `volumeAbove`, `avgVolumeAbove`, `marketCapAbove1e6`, `marketCapBelow1e6` (millions of dollars), `changePercAbove`, `changePercBelow` (others are refused). Only when `welcome.features` has `scanner` (IB). |
| `get_earnings` | `request_id`, `symbols` (`[]` = every symbol known) | The companies' earnings reports (forms 8-K with item 2.02 at SEC EDGAR whose text reports a quarter's or a year's results), answered with `earnings`. Only when `welcome.features` has `earnings`. |
| `get_news` | `request_id`, `symbols` (`[]` = the whole market's news), `limit` (50, at most 500), `start`? (only stories from then on), `end`? (only stories up to then: a past time span; only when `welcome.features` has `news_range`, a gateway without it ignores the field) | The newest news about the symbols, newest first, answered with `news`. Only when `welcome.features` has `news` (Alpaca; IB where the account has news providers: headlines only, `summary` and `url` empty, `source` the provider's code). |
| `subscribe` | `symbols`, `quotes` (true), `bars` (true) | Live `quote` and 1-minute `bar` messages for the symbols. |
| `unsubscribe` | `symbols` | Stops them. |

Order ids are chosen by the client: 1 to 48 characters from `A-Z a-z 0-9 _ - : .`, unique per
account. Quantities are whole shares. The gateway rounds prices to a valid tick: $0.01 from $1
up, $0.0001 below.

Every command except `get_bars`, `get_bars_many`, `get_assets`, `search_symbols`, `get_snapshots`, `get_scan`, `get_news`, `get_earnings`, `subscribe` and `unsubscribe` is answered with
a `reply`.
`ok: false` means it was refused, and `text` says why. An order that was sent shows its progress
in `order` messages.

Timeframes: `1m` `2m` `5m` `15m` `30m` `1h` `1D` `1W` `1M`.

## Gateway to client

| msg | Fields |
|---|---|
| `welcome` | `protocol`, `gateway` (name and version), `broker` (`alpaca`, `ibkr` (Interactive Brokers, through IB Gateway / TWS), or `simulated`: the gateway's simulated account, environment `paper`, account `SIMULATED`), `environment` (`paper` / `live`), `account`, `features` (what it answers beyond protocol 3's first messages: `assets`, `symbol_search`, `snapshots`, `market_snapshot`, `scanner`, `news`, `news_range`, `bars_many`, `sectors`, `earnings`, `iex_volume` (the volumes are one exchange's only, IEX: a few percent of the market's, next to none before the open; a screener lowers its volume thresholds); older gateways send none, older clients ignore it. Brackfast Gateway: Alpaca `assets`, `symbol_search`, `snapshots`, `market_snapshot`, `news`, `news_range`, `bars_many`, `sectors`, `earnings`, and `iex_volume` on the feed `iex` (the free plan); IB `assets` (Nasdaq Trader's symbol directory), `snapshots` (500 symbols a request at most, a market data line per symbol, held while asked for; the pre-market volume from IB's 30 minute bars of all hours, during the pre-market today's volume; no `market_snapshot`: IB Gateway stops answering after too many requests), `scanner` (IB's market scanner, one request a scan), `symbol_search`, `sectors`, `earnings`, and `news` where the account has news providers) |
| `status` | `state` (`starting` / `ready` / `error` / `stopping`), `trading_connected`, `market_data_connected`, `clients`, `text` (with `error` why the start failed; with `starting` why it still waits for the broker, e.g. "IB Gateway / TWS not running? ...", sent again whenever that changes, since 2026-12-22; else empty). A client shows its connection as up to the broker only with `state` `ready` and `trading_connected`: a gateway that waits for IB Gateway answers and sends a Welcome (after 15 s) with `state` `starting`. |
| `account` | `account`, `currency`, `equity`, `last_equity` (at the previous close), `cash`, `buying_power`, `daytrade_count`, `pattern_day_trader`, `ts` |
| `position` | `symbol`, `qty` (< 0 short; 0 = closed, sent once), `avg_price`, `current_price`, `market_value`, `unrealized_pl` |
| `order` | `id`, `symbol`, `side`, `type`, `qty`, `status`, `role`, `parent_id`, `leg_ids`, `limit_price`, `stop_price`, `tif`, `filled_qty`, `avg_fill_price`, `origin`, `reason`, `broker_id`, `created_at`, `updated_at`, `extended_hours` (optional: older gateways do not send it) |
| `fill` | `order_id`, `symbol`, `side`, `qty` (this fill), `price`, `ts`, `role` |
| `reply` | `command`, `id`, `ok`, `text` |
| `bars` | `request_id`, `symbol`, `timeframe`, `bars` (oldest first; each one an array `[ts, open, high, low, close, volume]`, `ts` = the bar's start), `text` (error), `name` (the instrument's name, e.g. `Apple Inc. Common Stock`; optional, "" when unknown) |
| `assets` | `request_id`, `assets` (by symbol; each one an array `[symbol, name, exchange, short, kind, sector, industry]`, `short` = whether it can be sold short: "easy" (easy to borrow), "hard" (hard to borrow), "no", "" not known (optional: older gateways send 3 elements); `kind` = what security it is: "stock", "etf", "etn", "adr", "preferred", "fund" (closed-end), "note" (listed debt), "unit", "warrant", "right", "" not known (optional: older gateways send 4 elements; with Alpaca from Nasdaq Trader's symbol directory, else from the name); `sector` = "technology", "health", "financial", "real_estate", "energy", "materials", "industrial", "consumer_discretionary", "consumer_staples", "communication", "utilities", "blank_check" (SPACs), "other", `industry` = the SEC's title of the company's SIC code ("Semiconductors & Related Devices"), both "" not known (optional: older gateways send 5 elements; when `welcome.features` has `sectors`: from SEC EDGAR, the gateway's own grouping of SIC codes; companies the SEC does not list, ETFs among them, have none; the first time filled in the background over some minutes, a later `get_assets` has more)), `text` (error) |
| `symbols` | `request_id`, `query` (the search's), `assets` (best first; arrays as in `assets`, `short` ""), `text` (error) |
| `bars_many` | `request_id`, `timeframe`, `bars` (symbol -> its bars as in `bars`, oldest first; a symbol without bars in that time left out), `text` (error) |
| `snapshots` | `request_id`, `snapshots` (by symbol; each one an array `[symbol, ts, last, prev_close, open, high, low, volume, close, prev_volume, premarket_volume, close_time]`, `ts` = the time of `last`, 0.0 = not known; `close` = outside the regular session its last close, the official one with the closing auction (Alpaca: the daily bar's close; pre-market the previous session's, after hours today's; a half day's earlier), the extended hours' change is measured against it, 0.0 during the session or where the source does not know it (optional: older gateways send 8 elements); `prev_volume` = the previous trading day's volume (the day `prev_close` closed), 0.0 where not known (optional: older gateways send 8 or 9 elements); `close_time` = when `close` was made, the session's end (a half day's 13:00), null where not known (no close; optional: older gateways send fewer elements); `premarket_volume` = the shares traded 4:00 - 9:30 New York on the latest trading day whose pre-market has begun (during it: so far; after the open: fixed), 0.0 where not known (Alpaca and IB for given symbols only, not the whole market; optional: older gateways send fewer elements); symbols the source does not know are left out), `delay` (how old the numbers are: `realtime` / `delayed` (15 minutes) / `end_of_day`), `text` (error) |
| `scan` | `request_id`, `code`, `symbols` (best first), `text` (error, e.g. IB's 162 for an unknown scan code; `symbols` empty) |
| `earnings` | `request_id`, `earnings` (by symbol: its company's reports of the last ten years, oldest first, only results: other item 2.02 filings (deliveries, slides for investors, a call's transcript, a trust's distribution) and preliminary results followed by the report within 45 days left out; while the gateway is still reading a filing's text it is sent; each when the SEC accepted it in New York's time, `"2026-11-02 16:30"`, or the date alone where the time is not known, `"2019-04-12"` (older reports of companies with very many filings); a symbol not read yet or not listed at the SEC is left out, one without reports has `[]`; the first time read in the background over some minutes, a later request has more), `text` (error) |
| `news` | `request_id`, `items` (newest first; each one a map: `id`, `time` (published, UTC), `headline`, `source` (e.g. `benzinga`), `symbols` (the ones it is about), `summary` (may be empty), `url` (its page at the source); empty fields left out), `text` (error) |
| `bar` | `symbol`, `ts`, `open`, `high`, `low`, `close`, `volume`, `complete` |
| `quote` | `symbol`, `ts`, `bid`, `bid_size`, `ask`, `ask_size` |
| `event` | `ts`, `level` (`info` / `warning` / `error`), `text`, `client`: log lines for the user |

### Orders

- `status` is one of `pending` (not acknowledged yet), `open`, `held` (a bracket leg waiting
  for its entry), `partially_filled`, `filled`, `canceled`, `expired` or `rejected`. The last
  four are final, and a final order is never sent again.
- `role` is one of `simple`, `entry`, `take_profit` or `stop_loss`. The legs point to their
  entry with `parent_id`, and the entry lists its legs in `leg_ids`.
- Orders placed elsewhere are reported too, with `origin` set to `external`. That includes the
  broker's web site, TradingView and other apps.
- Changes made elsewhere arrive as `order` messages with the same `id`, for example a leg
  dragged in TradingView.
- `fill` messages are sent once per execution. A client can just as well derive fills from
  `filled_qty`, which only grows.

### Live bars

- While a minute is forming, its bar is sent with `complete: false`, at most 4 times a second
  and only when it changes. It is built from trades: the prices from those the broker's bars count (not
  odd lots, average price or derivatively priced trades, ...), the volume from all.
- Subscribed in the middle of a minute, the forming bar first holds the trades since the
  subscription; a few seconds later it is sent again with the whole minute so far (the broker's
  earlier trades of that minute), from then on as usual. When the minute ends before that, its
  complete bar takes over as always.
- Shortly after the minute ends, the broker's own bar for it arrives with `complete: true` and
  replaces the forming one. A correction of a complete bar comes as another `complete: true`
  bar with the same `ts`. Both can come after the next minute's first forming bar: a client
  replaces the minute it belongs to, not the newest one.
- Quotes are sent at most 10 times a second per symbol, always the newest.
