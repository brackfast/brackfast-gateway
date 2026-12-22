# Changes

What each version brings, for users. The build writes the section of the version it builds to
`dist/brackfast-gateway-<version>-changes.md`, next to the archives (for the website). Add a section
`## X.Y.Z` before tagging `vX.Y.Z`; the newest comes first.

## Unreleased

- **The status says why it waits for IB Gateway**: while IB Gateway / TWS is not running (or its paper trading
  notice is not accepted yet) the status the apps get says so in its text (state `starting`, no trade updates), so
  Brackfast Charts shows "IB Gateway / TWS not reached" in place of a green light. Cleared once it connects.
- **IB Gateway closed: the apps are told**: with IB Gateway closed while everything ran, the gateway's window said
  disconnected, but the status sent to the apps still said the trade updates were connected (Brackfast Charts' light
  stayed green). Now they get it, and again once IB Gateway is back.
- **A new welcome once IB Gateway is there**: an app that connected while the gateway waited for IB Gateway got a
  welcome without the account and without IB's features (news stayed off until a restart). Once IB Gateway is
  connected the gateway sends it the welcome again, with the account, the features, the orders and positions.
- **The free feed says so**: on Alpaca's `iex` feed (the free plan) the gateway's welcome carries the feature
  `iex_volume`: its volumes are the IEX exchange's only, a few percent of the market's. Brackfast Charts lowers the
  example screens' volume thresholds for it. `sip` and Interactive Brokers do not send it.
- **Log in names the account file's full path**: "put key_id and secret_key into %APPDATA%\brackfastgw\config.cfg"
  (Linux, macOS: ~/.config/brackfastgw/config.cfg) instead of "config.cfg in the gateway's folder".

- **IB: pre-market volume in the snapshots**: with Interactive Brokers a watchlist's snapshots now carry the
  pre-market volume (4:00 - 9:30 New York), as with Alpaca: during the pre-market today's volume, after the open the
  sum of the pre-market's 30 minute bars (one request per symbol and day). Screens with a pre-market volume rule work
  on IB. IB's bars count fewer shares than Alpaca's (seen on 14 December 2026: SPY 0.62M against 1.21M, TSLA 0.54M
  against 2.35M): IB leaves some trades out of its volume.

- **Exceptions to local connections only**: Settings, Gateway tab, under "Allow local connections only": the IP
  addresses of other computers that may connect too (separated by commas; a whole network as 192.168.1.0/24). Any
  other computer is refused. With exceptions the gateway listens on every network interface; `--host` ignores them.
- **Extended hours by broker**: which orders may trade outside 9:30 - 16:00 depends on the broker now: Alpaca limit
  orders with Day, Interactive Brokers limit and stop limit orders with Day or GTC (a plain stop gets IB's "Outside
  Regular Trading Hours is ignored"). Before, every broker had Alpaca's rule. Every `order` message says whether it
  is for the extended hours (`extended_hours`), also for orders placed elsewhere.
- **IB: a stop order sent with outside RTH** is no longer reported as rejected: IB places it and only says the
  attribute is ignored (2109); the order shows as working, without extended hours.
- **Restart after Save**: settings saved while the gateway runs (another broker, port, data feed ...): it asks
  "Restart the gateway now?"; OK stops it and starts it again with the new settings, the same account and the
  keys entered at the login (no more quitting and starting it by hand). Cancel: they apply from the next start.
- **Interactive Brokers**: Settings, Gateway tab, Broker "Interactive Brokers" (or `--broker ibkr`): the gateway
  connects to IB Gateway / TWS (you start it and log in there) for the account, the orders and the market data. Its
  host, port and client id are settings (127.0.0.1, 4002, 31). Brackets (market, limit, stop, stop limit entries),
  OCOs, replace, cancel, close position and flatten; history through the bar cache (`ib.sqlite`), live quotes and
  bars, the symbol search, news (where the account has IB news providers) and earnings reports. A paper gateway
  refuses a live IB login. This moved here from Brackfast Orders (with `ibkrio`, now MIT in the gateway): the
  gateway is the only IB client, so every app sees and changes the same orders. Older clients are not affected
  (`welcome.broker` is `ibkr`).
- **Screens on Interactive Brokers, on watchlists**: with IB the gateway now gives a screener the list of assets
  (Nasdaq Trader's directory of listed US securities, with each one's kind and the SEC's sectors: the asset types and
  sectors filters work) and the numbers of a watchlist (up to 500 symbols): last, previous close, the day's volume,
  open, high and low, the previous day's volume (from the daily bars, kept in `ib.sqlite`). A watchlist of 30 takes
  some 3 - 6 seconds the first time; its market data lines stay open while it is asked for (up to 50), so a refresh
  costs IB nothing. Not on IB: the whole market as a screen's universe (IB Gateway stopped answering any data request
  after some 13,000 requests, twice in a test, until it was restarted), and the pre-market volume.
- **IB's market scanner**: with IB a screener can ask IB's own scans (top gainers and losers, gaps, hot by volume,
  most active, new 52-week highs and lows, ...) with filters for price, volume and market cap: IB looks through the
  whole US market on its servers and sends the 50 best, for one request (about a second). Brackfast Charts uses it as
  a screen's universe.
- **Started by the apps**: Brackfast Orders (and later Charts and the Simulator) bring the gateway along and start
  it when none runs on its port. Started so, its window opens minimized (unless it asks for the keys), and it ends
  by itself once that app has closed and no client is connected any more. A gateway started by hand is never
  stopped by an app.
- **One gateway per port**: a second gateway started on a port in use says so and ends (before, it failed to listen).
- **config.cfg**: when the gateway's folder has none, the shared `%APPDATA%\brackfastgw\config.cfg` (beside the
  settings) is used, and a new template is written there; the gateway inside an app's folder always uses the shared
  one. A config.cfg in the gateway's own folder is used as before.
- **Earnings reports**: clients can ask for each company's earnings reports of the last ten years (the forms 8-K
  with item 2.02 at SEC EDGAR, with the time the SEC accepted them, so before the open or after the close can be
  told; older ones of companies filing very much, banks for instance, with their date only). Read with the sectors,
  in the background, and every 30 minutes the new ones. A gateway that kept sectors before reads every company once
  more (some 20 minutes). Brackfast Charts' screener uses them. Older clients are not affected.
  Only results: each filing's text is read, and those that are not a quarter's or a year's results (Tesla's
  deliveries, slides for investors, a call's transcript days later, royalty trusts' monthly distributions,
  preliminary results weeks before the report) are left out. The ten years kept are read in the background,
  newest first, some 150,000 filings in about 5 hours, the log saying how far; until then they are sent as before.
  A filing that could not be read (a timeout, a dropped connection) is asked again at the end, up to three times,
  the log saying why; 100 % is shown only when every one is read.
- **Cache tab** (was Bar Cache): beside the bars kept per data source, what was read from SEC EDGAR (companies,
  earnings reports, the file's size; Clear reads them anew) and the asset kinds from Nasdaq Trader's directory.
- **Sectors and industries**: the list of assets gives each company's sector (technology, health care, financial,
  energy ... and blank checks for SPACs) and its industry ("Semiconductors & Related Devices"), from the industry
  codes (SIC) the SEC keeps for every company that files with it. Read in the background from the gateway's start
  (no client needed), the first time for some 15 minutes, its progress in the log (`sectors: ...`), then kept beside the settings (`sec-sectors.json`) and renewed after 90 days; ETFs and companies the
  SEC does not list have none. Brackfast Charts' screener can keep chosen sectors. Older clients are not affected.
- **Asset types**: the list of assets says what each symbol is: stock, ETF, ETN, ADR, preferred share, closed-end
  fund, listed note, unit, warrant or right (with Alpaca as the data source, from Nasdaq Trader's daily symbol
  directory, read when the list is asked; without it from the names). Brackfast Charts' screener can keep or leave
  out ETFs and the others. Older clients are not affected.
- **Many symbols' bars at once**: clients can ask for up to 200 symbols' bars in one request (with Alpaca as
  the data source): Brackfast Simulator's daily bars of the whole market, about 70 requests instead of 13,000.
  Older clients are not affected.
- **Bar Cache tab: Yahoo gone**: the bar cache file left from Yahoo Finance (removed in 0.6.0) is deleted when the
  gateway starts, so it is no longer listed.

## 0.6.1

- **Massive removed** as a data source for now (`--massive`, Settings "Data source", "Use Massive" in the login
  dialog): it comes back once it is tested better. A gateway set to it starts with Alpaca again. The simulated
  account stays, on Alpaca's prices.

## 0.6.0

- **Yahoo Finance removed** as a data source (`--yahoo`, Settings "Data source", "Use Yahoo Finance" in the login
  dialog): it used Yahoo's web site without an interface meant for programs. A gateway set to it starts with Alpaca
  again; without an Alpaca account, Massive's data (with its API key) and the simulated account remain.
- **News**: clients can ask for the newest news about symbols (or the whole market's), from a given day on (headline, time, source, the symbols it is about,
  a summary and a link): Brackfast Charts' news table in the screener. With Alpaca as the data source;
  not with Massive. Older clients are not affected.
- **Symbol search**: a client's symbol box asks for the symbols matching what is typed (the start of a symbol, or a
  word of the name) and gets the best ten, with their names: Brackfast Orders' list under its symbol field, without
  sending the whole list of symbols. With Alpaca and Massive (from their list of symbols).
- **A screener's data**: two new messages for clients (Brackfast Charts' watchlists and screener): the list
  of symbols, and many symbols' numbers of the day at once (last, previous close, open, high, low, volume,
  the previous day's volume, and with Alpaca for given symbols the pre-market volume).
  Alpaca: real-time (or 15 minutes delayed with `delayed_sip`). Massive on every plan: with snapshots (Starter
  and more) as the plan delivers them, on the free plan the last trading day's end-of-day numbers (the whole
  market in one request). Outside the regular session also the
  session's last close, for the change in extended hours (Alpaca from its market calendar, Massive with a paid
  plan). With Alpaca the list of symbols also says whether each one can be sold short (easy or hard to borrow).
  Older clients are not affected.
- **Massive as the data source** (formerly Polygon.io): market data with a Massive API key, put into
  config.cfg under `[massive]`. Use it with "Use Massive" in the login dialog, Settings "Data source", or
  `--massive`. History as far back as the plan reaches, and live bars, 15 minutes delayed or real time (with
  bid and ask) as the plan allows. The account is the simulated one.

## 0.5.1

(0.5.0 was not published: its launcher had another name.)

- **New name: Brackfast Gateway** (formerly the Alpaca Gateway): it is no longer for Alpaca alone (Yahoo
  Finance, the simulated account). The folder is now brackfast-gateway, the launcher
  brackfast-gateway.cmd. At its first start it takes over the Alpaca Gateway's settings, simulated account and
  stored bars, and, unzipped next to the old alpaca-gateway folder, its config.cfg. A taskbar pin of the
  old launcher still starts the old gateway: pin the new one.
- **Settings:** "Check for updates at start" moved to the About tab, next to Check for updates; it is
  saved as soon as it is clicked.
- **Yahoo Finance as the data source (unofficial):** market data without an account or keys: "Use Yahoo
  Finance" in the login dialog, Settings "Data source", or `--yahoo`. History (1m for 30 days, up to 1h
  for 60 days, daily and longer for years) and live prices, with the simulated account. Yahoo has no
  public API: it can stop working at any time, and its terms of use apply.
- **Bar cache:** the gateway keeps the historical bars it has fetched on disk, one file per data feed.
  A chart opened again gets its history from there and Alpaca is asked only for the newest bars and for
  what is missing. Settings: on / off and a size limit; the window's new Bar Cache tab shows each data
  feed's cache with its size, with Clear and Clear All.
- **Simulated account:** Settings, tab Simulation, "Simulated account" (or `--simulate`): orders stay in the gateway and
  fill from Alpaca's quotes (buys at the ask, sells at the bid), no order reaches Alpaca. Brackets, OCOs,
  replace, cancel, close and flatten work as before; the account starts with a cash amount you set, is
  kept across restarts and can be reset. Trading apps see a paper account named SIMULATED.
- **Cleaner controls:** flat buttons, no shadow line under the outlines, 2 px corners, a little
  taller fields and buttons (20 px), 4 px between them; the same look as Brackfast and Chartfast.

## 0.4.0

- **The first minute of a chart:** a chart opened in the middle of a minute now gets that minute's
  bar with its real open, high and low a few seconds later (the minute's earlier trades, fetched
  from Alpaca). Before, it showed only the trades since it was opened, often as a gap from the
  previous bar, until Alpaca's complete bar replaced it after the minute.

## 0.3.1

- **The instrument's name:** the answer to a history request (`bars`) carries the asset's name from
  Alpaca (`name`, optional in the protocol), for example for a chart's title.

## 0.3.0

- **Settings across versions:** a setting the gateway can not read now costs only that setting (before,
  every setting of paper and live was reset); settings of a newer version survive going back to an older
  one.

## 0.2.0

- **One port for paper and live:** trading programs connect to ws://127.0.0.1:4102/ for either account
  (before, a live account was on 4101). The port can still be changed in the settings.
- **Paper or live at a glance:** the account shows in blue for paper, orange for live.
- **Live bars without false wicks:** the forming minute takes its prices only from the trades Alpaca's own
  bars count. Odd lots at old prices and trades priced off the market (average price, derivatively priced)
  drew long wicks into it until the minute's bar arrived. A late trade of a finished minute no longer
  starts a forming bar for it again.
- **Another account file:** `--config FILE` reads the account from FILE instead of config.cfg (for
  example one file per account).
- **Check for updates:** at start (Settings, Gateway) and with Check for updates in Settings, About; a
  newer version shows as a line under the account bar, with the download page a click away.
- **CTRL-C in the terminal:** stops the gateway as Quit does, without an error message (a second CTRL-C
  closes the window at once).
- **About in Settings:** the version, the update check and the licenses are a tab of Settings now. The
  licenses of the software the gateway ships with are in THIRD-PARTY-LICENSES.txt (Open the licenses);
  before, those of Dear ImGui, GLFW and two fonts were missing.
- **A bolder icon:** easier to see in the title bar and the taskbar.

## 0.1.0

The first release.

- **One place for your Alpaca API key:** trading programs connect to the gateway on your computer
  instead of to Alpaca, and need no keys of their own.
- **Paper and live accounts:** the keys come from config.cfg or are entered at start and kept in
  memory only; a live account needs a deliberate extra step.
- **Orders:** bracket orders, single orders, one-cancels-other exits, changing and cancelling
  orders, closing positions. Every order is checked before it goes to Alpaca.
- **Tracking:** orders placed elsewhere (Alpaca's website, other programs) are followed too; account
  and positions reach the programs whenever they change.
- **Market data:** historical bars, live one-minute bars and quotes from IEX (free), SIP or delayed
  SIP.
- **Window:** the account, the status of every connection, the connected programs and a log;
  settings for the data feed, the port and local-only connections.
- **Windows and Linux:** one folder that runs as it is, nothing to install.
