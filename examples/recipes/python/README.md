# Recipes in Python (gRPC)

Needs Python 3.9 or newer and a running TickerAll Node. What each recipe does: [../README.md](../README.md).

```sh
cd examples/recipes/python
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

# Generate the gRPC client from the proto (writes tickerall/node/v1/*.py here).
python -m grpc_tools.protoc -I ../../../proto --python_out=. --grpc_python_out=. \
  tickerall/node/v1/node.proto

export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional

SYMBOLS=EURUSD,GBPUSD python ticks.py   # Ctrl-C to stop
python events.py                        # Ctrl-C to stop
SYMBOL=EURUSD TIMEFRAME=H1 HOURS=72 python export.py
SYMBOL=EURUSD python demo_trade.py      # demo accounts only
ACCOUNTS_FILE=accounts.txt python multi_account.py
```

demo_trade.py output looks like:

```
Opened session for 12345678 (warm=True)
BTCUSDm bid=... ask=...
  account_type='Demo'
OpenMarket: ok=True accepted=True ticket=... retcode=10009 detail='accepted'
  account_type='Demo'
ModifyPosition: ok=True accepted=True ticket=... retcode=10009 detail='accepted'
  account_type='Demo'
ClosePosition: ok=True accepted=True ticket=... retcode=10009 detail='accepted'
Closed session s...
```
