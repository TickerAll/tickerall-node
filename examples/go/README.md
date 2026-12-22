# Go example (gRPC)

Needs Go 1.26+ (Go 1.21 or newer downloads it automatically) and a running TickerAll Node. The generated client is checked in under `gen/`;
`./generate.sh` regenerates it from the proto (needs `protoc`, `protoc-gen-go` and
`protoc-gen-go-grpc`).

```sh
cd examples/go
export TICKERALL_API_KEY=...            # your TickerAll API key
# export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging only
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
go run .                                # add DEMO_TRADE=1 to trade (demo accounts only)
```

All environment variables: see the [README](../../README.md#examples).
