# Rust example (gRPC, tonic)

Needs a current stable Rust toolchain and a running TickerAll Node. `build.rs` compiles the proto with `protox`
(pure Rust), so no `protoc` is needed.

```sh
cd examples/rust
export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
cargo run --release                     # add DEMO_TRADE=1 to trade (demo accounts only)
```

All environment variables: see the [README](../../README.md#examples).
