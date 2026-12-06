# Python example (gRPC)

Needs Python 3.9 or newer and a running TickerAll Node.

```sh
cd examples/python
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

# Generate the gRPC client from the proto (writes tickerall/node/v1/*.py here).
python -m grpc_tools.protoc -I ../../proto --python_out=. --grpc_python_out=. \
  tickerall/node/v1/node.proto

export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
python quickstart.py                    # add DEMO_TRADE=1 to trade (demo accounts only)
```

Output looks like:

```
Health: status=ok version=0.1.0
CreateSession: warm=True in 5.4s
GetAccount: type=Demo balance=100000.0 equity=100000.0 leverage=500
ListPositions: 0 open
  tick #1 BTCUSD bid=... ask=...
StreamTicks BTCUSD: 902 ticks in 20s
CloseSession: closed=True
```

All environment variables: see the [README](../../README.md#examples).
