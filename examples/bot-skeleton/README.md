# Trading bot skeleton (Python, gRPC)

A starting point for a bot: it streams ticks, feeds them to a signal, checks risk caps and
places orders. The signal is a placeholder moving-average cross (marked `REPLACE THIS` in
[`bot.py`](bot.py)); put your own logic there.

**Read-only by default.** Without `DEMO_TRADE=1` it requests a read-only grant and only logs
what it would do. With `DEMO_TRADE=1` it trades, but only on an account the broker reports as
`Demo`, checked right before every order. On Ctrl-C (or SIGTERM) it closes the positions it
opened.

Needs Python 3.9 or newer and a running TickerAll Node.

```sh
cd examples/bot-skeleton
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m grpc_tools.protoc -I ../../proto --python_out=. --grpc_python_out=. \
  tickerall/node/v1/node.proto

export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
SYMBOL=EURUSD python bot.py             # read-only: logs what it would do
DEMO_TRADE=1 python bot.py              # trades, demo accounts only
```

| Variable | Meaning |
|---|---|
| `SYMBOL` | Symbol to watch and trade (default `EURUSD`) |
| `LOTS` | Volume of each order (default `0.01`) |
| `MAX_LOTS` | Largest order allowed (default `0.01`); also set as the grant's `maxLots`, so the node refuses anything bigger |
| `MAX_OPEN_POSITIONS` | No new order while the account holds this many positions (default `1`) |
| `COOLDOWN_SECONDS` | Minimum time between two orders on the symbol (default `300`) |
| `FAST_TICKS`, `SLOW_TICKS` | Window sizes of the placeholder signal (default `20`, `100`) |
| `DEMO_TRADE` | `1` to place orders (demo accounts only) |

On a signal the bot first closes its own positions on the other side (it never touches
positions it did not open), then opens one in the signal's direction if the caps allow.
`MAX_OPEN_POSITIONS` counts every open position on the account. Output looks like:

```
21:22:02 session open: account_type='Demo' balance=...
21:22:02 watching ticks (Ctrl-C to stop)
21:22:20 signal: sell BTCUSDm (bid=... ask=...)
21:22:20   WOULD open sell 0.01 BTCUSDm (read-only; DEMO_TRADE=1 to act on a demo account)
21:22:23 signal: buy BTCUSDm (bid=... ask=...)
21:22:23   skip buy: cooldown, 27s left
```

The other environment variables: see the [README](../../README.md#examples).
