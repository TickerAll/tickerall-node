# Recipes

Small, runnable programs for common jobs, in Python and TypeScript. Each one does one thing;
the grant and session plumbing is shared in one helper per language
([`python/node_client.py`](python/node_client.py), [`typescript/node-client.ts`](typescript/node-client.ts)).

| Recipe | What it does | Python | TypeScript |
|---|---|---|---|
| ticks | Streams every tick of one or more symbols (`SYMBOLS=EURUSD,GBPUSD`) until Ctrl-C, renewing the grant in place | `python ticks.py` | `npm run ticks` |
| events | Prints positions opened, changed and closed, account changes and pending orders as they happen, until Ctrl-C | `python events.py` | `npm run events` |
| export | Writes candles (`SYMBOL`, `TIMEFRAME`, `HOURS`), closed positions and deals to CSV files | `python export.py` | `npm run export` |
| demo-trade | Market order with SL/TP, moves the SL/TP, closes. **Demo accounts only**: refuses unless the account type is `Demo`, checked before each trade; Ctrl-C still closes the position | `python demo_trade.py` | `npm run demo-trade` |
| multi-account | One grant for several accounts, one session each; prints each balance and a tick | `python multi_account.py` | `npm run multi-account` |

Setup: [Python](python/README.md) · [TypeScript](typescript/README.md). On staging (early
access), set `TICKERALL_API_URL=https://api.staging.tickerall.com`; omit it for production.

If the node already holds a session for the account (opened by your app or another recipe),
the single-account recipes use it and leave it open; otherwise they open one and close it when
they finish.

## Settings

The recipes read the same environment as the [quickstarts](../../README.md#examples)
(`TICKERALL_API_KEY`, `TICKERALL_API_URL`, `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER`,
`MT5_HOST`, `MT5_PORT`, `NODE_GRPC_ADDR`, `NODE_GRPC_CA`, `SYMBOL`, `GRANT_TTL_SECONDS`), plus:

| Variable | Recipe | Meaning |
|---|---|---|
| `SYMBOLS` | ticks | Comma-separated symbols (default: `SYMBOL`, else `EURUSD`) |
| `TIMEFRAME` | export | Candle timeframe: `M1`, `M5`, `M15`, `M30`, `H1`, `H4`, `D1`, ... (default `H1`) |
| `HOURS` | export | How far back the candles go (default `24`, up to `720`) |
| `OUT_DIR` | export | Folder for the CSV files (default: the current folder) |
| `ACCOUNTS_FILE` | multi-account | A file with one `login,server,password` per line (`#` starts a comment) |
| `ACCOUNTS` | multi-account | Instead of the file: `login@server,login@server`, each password in `MT5_PASSWORD_<login>` |

For multi-account, `SYMBOL` is a prefix: the tick is for the first symbol whose name starts
with it, so `EURUSD` also finds `EURUSDm` or `EURUSD.pro`. Keep the accounts file private
(`chmod 600`); it holds broker passwords.
