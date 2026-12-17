The Brackfast Gateway (formerly the Alpaca Gateway) runs on your computer between your trading
programs and the market: your Alpaca account (https://alpaca.markets), your Interactive Brokers
account (through IB Gateway or TWS), or a simulated account on Alpaca's prices. It is the only program
that holds your Alpaca API key, and the only one connected to IB. Your trading
programs connect to the gateway, and the gateway places their orders and passes on account
updates and market data.

Nothing needs to be installed: everything the gateway needs is in this folder.


COMING FROM THE ALPACA GATEWAY
------------------------------

The Brackfast Gateway is the Alpaca Gateway under a new name. At its first start it takes over the
Alpaca Gateway's settings, simulated account and stored bars. Unzipped next to the old
alpaca-gateway folder, it also copies config.cfg from there; otherwise copy config.cfg over
yourself, or enter the keys in the window. A taskbar pin of "Alpaca Gateway.cmd" still starts
the old one: pin "brackfast-gateway.cmd" instead.


STARTING THE GATEWAY
--------------------

- Windows: double-click "brackfast-gateway.cmd".
- Linux: double-click brackfast-gateway, or run ./brackfast-gateway in a terminal.

The first start writes config.cfg (see "Your Alpaca account" below). If config.cfg
has no API key, the window asks for one:

1. Choose Paper or Live at the top.
2. Enter the Key ID and Secret Key of that Alpaca account. You create them on Alpaca's dashboard,
   under API Keys.
3. Click Log in.

Keys entered in the window are kept in memory for this run only and never written to a file.

Once logged in, the window shows:

- The account: a blue PAPER ACCOUNT bar, or an orange LIVE ACCOUNT bar.
- Connection Status: the connections to Alpaca (trading, the trading stream, the market data
  stream) and to your trading programs. Green rows are up, red rows are down; the gateway
  reconnects by itself. The market data stream stays grey until a program asks for market data.
- Clients: the trading programs connected right now.
- Log: what the gateway did, newest last.

Keep the gateway running while you trade. Closing its window (after a confirmation) stops it, and
your trading programs then lose their connection.

Only one gateway runs per port: a second one started on the same port says so in its log and ends.


STARTED BY BRACKFAST ORDERS, CHARTS OR SIMULATOR
------------------------------------------------

The Brackfast apps bring the gateway along and start it themselves when none is running: you need
not start it first. A gateway started so opens its window minimized (in the taskbar), unless it
has to ask for your API key. It ends by itself once the app that started it has closed and no
program is connected to it any more (so closing Orders while Charts still uses it keeps it running).
A gateway you started yourself is never stopped by an app.


CONNECTING YOUR TRADING PROGRAM
-------------------------------

Point your trading program at:

    ws://127.0.0.1:4102/

The same for a paper and a live account. The port can be changed in the settings.


YOUR ALPACA ACCOUNT: config.cfg
-------------------------------

config.cfg holds the account: the one in this folder if there is one, else the shared one in the
settings folder (%APPDATA%\brackfastgw\config.cfg on Windows, ~/.config/brackfastgw/config.cfg on
Linux). The gateway that comes with a Brackfast app always uses the shared one, so every app's
gateway finds the same keys. The gateway only reads it and never writes your keys into it. Open it
with a text editor:

    [alpaca]
    environment = paper        ; paper | live
    key_id =
    secret_key =

- environment: paper (practice money) or live (real money).
- key_id, secret_key: your Alpaca API key. Fill them in to log in automatically at every start, or
  leave them empty to enter them in the window each time.

Anyone who can read config.cfg can trade your account. If you fill in the keys, keep the folder
private.

Another file instead of config.cfg, for example one per account: start the gateway with
--config and the file's name (see Options). It is written the same way.


TRADING WITH REAL MONEY
-----------------------

A live account needs one extra step, so that it is never started by accident:

- With the keys in config.cfg (environment = live), start the gateway with the option --live.
  Without it, the gateway refuses to start.
- Without keys in config.cfg, choose Live in the login window.

The window shows the orange LIVE ACCOUNT bar while the gateway trades with real money.


SETTINGS
--------

Click the gear in the window's title bar (its About tab shows the version and the software the
gateway uses). Paper and live have separate settings. Click Save: while the gateway runs it
asks whether to restart now (the new settings apply from the next start). OK restarts it with
the same account; connected clients lose their connection meanwhile.

- Data feed: where the market data comes from.
    iex          free, from the IEX exchange only
    sip          all US exchanges (a paid Alpaca subscription)
    delayed_sip  all US exchanges, 15 minutes delayed
- Socket Port: the port your trading programs connect to (default 4102).
- Allow local connections only: on by default, so that only programs on this computer can connect.
  Turn it off only to trade from another computer in a network you trust: any computer that
  reaches the port can then trade your account.
- Exceptions: with local connections only, the IP addresses of other computers that may connect
  too, separated by commas (for example 192.168.1.20, 192.168.1.21; a whole network as
  192.168.1.0/24). Every other computer is refused. Each computer listed can trade your account.
- Quotes, Forming bar: how often, at most, the gateway sends a symbol's newest quote and its
  forming one-minute bar to your trading programs, in milliseconds (default 100 and 250).
- Check for updates at start (the About tab, saved at once): on by default (see Updates).

The settings are stored in:

    Windows:  %APPDATA%\brackfastgw\settings.json
    Linux:    ~/.config/brackfastgw/settings.json

They hold no API keys.


CACHE
-----

The gateway keeps the historical bars it has fetched on disk, so a chart opened again gets its
history at once and Alpaca is asked only for the newest bars. Settings, "Keep historical bars on
disk" switches it off; "At most ... MB per data source" limits its size (the bars used longest ago
go first). Each data feed (iex, sip, delayed_sip) has a file of its own. The Cache tab of the
gateway's window (next to Clients and Log) lists them with their sizes; Clear empties one, Clear
All Bars every one. The files are in:

    Windows:  %APPDATA%\brackfastgw\bar-cache
    Linux:    ~/.config/brackfastgw/bar-cache/

The files hold market data only and can be deleted at any time.

The same tab lists what the gateway reads from SEC EDGAR for screeners: each company's sector and its
earnings reports of the last ten years (`sec-sectors.json` beside the settings; read in the background,
the first time some 20 minutes; Clear reads it anew), and the asset kinds (stock, ETF ...) from Nasdaq
Trader's symbol directory, kept in memory only.


INTERACTIVE BROKERS
-------------------

Settings (the gear), tab Gateway, Broker "Interactive Brokers", Save, and OK to the restart. Instead of
Alpaca it now uses your IB account and IB's market data:

1. Start IB Gateway (or TWS) and log in there, to your paper account (or the live one, with a gateway
   started for live). The gateway refuses a login of the other kind.
2. In IB Gateway / TWS: Configure, Settings, API: "Enable ActiveX and Socket Clients" (TWS), the
   socket port, and "Allow connections from localhost only".
3. In the gateway's settings: IB host (127.0.0.1), IB port (IB Gateway 4002 paper, 4001 live; TWS
   7497 paper, 7496 live) and the client id (31).

The client id: IB lets only the program (client id) that placed an order change or cancel it. Your
trading programs all go through the gateway, so they share its id and see and change the same orders.
Keep it; a program of your own connected to IB directly needs another id.

With IB there are charts (history, live quotes and bars), orders, the symbol search, news (where your
IB account has news subscriptions) and earnings reports. Screens run on IB's scans (IB ranks the whole
market and sends 50 symbols each) or on a watchlist; a screen over the whole market needs Alpaca. Without a market data subscription at IB, prices are 15 minutes late.

When IB Gateway is not running yet, the gateway waits for it and connects as soon as it can.


SIMULATED ACCOUNT
-----------------

Settings, tab Simulation, "Simulated account" (Save, and OK to the restart): orders no longer go to Alpaca. They stay
in the gateway and fill from Alpaca's quotes; your Alpaca keys are used for the market data only.
The account bar says SIMULATED ACCOUNT, and trading apps see a paper account named SIMULATED.

    - A buy fills at the ask, a sell at the bid, always the whole order.
    - A limit order fills at its limit once the price reaches it, a stop at the price once it
      passes the stop.
    - Fills happen from 09:30 to 16:00 New York, as at the exchange. "Fill outside regular hours"
      fills whenever there is a price, also at night with the last price of the closed market.
    - The account starts with the "Starting cash" and is kept across restarts. "Reset the
      simulated account" in the settings makes it new.

It is for trying things out and for testing apps. Real fills are worse than simulated ones: there
is no queue, no partial fill, and no fee, margin or buying power rule.


UPDATES
-------

At start, the gateway asks the website which version is the newest; only that request is sent,
nothing about you or your account. When there is a newer one, a green line under the account bar
says so, with a button for the download page (x hides it). Settings, About: Check for updates.
Without a window (--headless) the log says it.


OPTIONS
-------

Options can be added to the start, for example in a Windows shortcut to "brackfast-gateway.cmd" or
after ./brackfast-gateway on Linux:

    --config FILE   the account from FILE instead of config.cfg (FILE must exist)
    --live          start with the live account of config.cfg (or of FILE)
    --headless      no window (config.cfg or FILE must then hold the keys)
    --simulate      a simulated account for this start (see SIMULATED ACCOUNT)
    --port PORT     the port for this start, instead of the setting
    --host ADDRESS  the network address to listen on, instead of the setting


IF SOMETHING GOES WRONG
-----------------------

The gateway writes its log to brackfastgw.log in this folder. If the gateway does not start or does
something unexpected, look there first, and send that file along with any question.


REMOVING IT
-----------

Delete this folder, and the settings folder listed under Settings.


LICENSES
--------

The Brackfast Gateway is free software under the MIT license (LICENSE). python/ is a standalone
Python with the libraries the gateway uses; their copyright notices and licenses are in
THIRD-PARTY-LICENSES.txt (also Settings, About: Open the licenses).
