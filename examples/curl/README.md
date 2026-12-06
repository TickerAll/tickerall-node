# curl example (HTTP)

Needs `curl` and a POSIX shell. The script parses the few JSON fields it needs with `sed`; use
`jq` or a JSON library in real code.

```sh
cd examples/curl
export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
sh quickstart.sh                        # add DEMO_TRADE=1 to trade (demo accounts only)
```

For a node that serves TLS: `NODE_URL=https://<host>:8080 CURL_CA_BUNDLE=ca.pem sh quickstart.sh`.

The HTTP API has no streams; live ticks and account events are on gRPC (see the other
examples). All routes: [docs/api.md](../../docs/api.md#http-api).
