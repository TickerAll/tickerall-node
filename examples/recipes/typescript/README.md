# Recipes in TypeScript / Node.js (gRPC)

Needs Node.js 18+ and a running TickerAll Node. The client is loaded from the proto at run
time with `@grpc/proto-loader`, so there is no code generation step. What each recipe does:
[../README.md](../README.md).

```sh
cd examples/recipes/typescript
npm install

export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional

SYMBOLS=EURUSD,GBPUSD npm run ticks     # Ctrl-C to stop
npm run events                          # Ctrl-C to stop
SYMBOL=EURUSD TIMEFRAME=H1 HOURS=72 npm run export
SYMBOL=EURUSD npm run demo-trade        # demo accounts only
ACCOUNTS_FILE=accounts.txt npm run multi-account
```

`uint64` values (logins, tickets, sequence numbers) are strings in this client
(`longs: String`), so no precision is lost. An optional field the node has not received yet
is `undefined`; `0` is a real zero.
