# TypeScript / Node.js example (gRPC)

Needs Node.js 18+ and a running TickerAll Node. The client is loaded from the proto at run
time with `@grpc/proto-loader`, so there is no code generation step.

```sh
cd examples/typescript
npm install

export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
npm start                               # add DEMO_TRADE=1 to trade (demo accounts only)
```

`uint64` values (logins, tickets) are strings in this client (`longs: String`), so no precision
is lost.

All environment variables: see the [README](../../README.md#examples).
