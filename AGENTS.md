# AGENTS.md

Guidance for coding agents working in this repository. Humans: start with the
[README](README.md).

## What this repository is

The guide, API contract and examples for **TickerAll Node**, a self-hosted service that runs
in Docker on your own machine and connects your MT5 broker accounts to your application. The
node itself ships as a Docker image (`registry.tickerall.com/tickerall/node`); its source is
not in this repository.

| Path | What it holds |
|---|---|
| `README.md` | Install, configuration, examples, troubleshooting. |
| `docs/api.md` | The full HTTP and gRPC API: grants, sessions, streams, errors, limits. |
| `docs/production.md` | Running the node in production: TLS, compose, monitoring, upgrades. |
| `proto/tickerall/node/v1/node.proto` | The gRPC contract. HTTP JSON uses the same field names. |
| `examples/{curl,python,typescript,go,rust}` | Quickstarts: grant, health, session, account, positions, ticks, close. |
| `examples/recipes/{python,typescript}` | One job per file: `ticks`, `events`, `export`, `demo_trade` / `demo-trade`, `multi_account` / `multi-account`. Grant and session plumbing lives in `node_client.py` / `node-client.ts`. |
| `examples/docker` | The node alone in docker compose. |
| `examples/compose-app` | The node plus a sample app container, no port published. |
| `examples/bot-skeleton` | A trading-bot skeleton with risk caps; read-only unless `DEMO_TRADE=1` on a demo account. |
| `examples/benchmark/{python,go}` | Latency benchmark (`bench.py`, `go run .`): unary calls, tick delivery, session open, demo trades (opt-in, `BENCH_TRADES`). The Go one imports the Go quickstart's `gen/`. |

When code and docs disagree, `node.proto` and `docs/api.md` describe the node's behaviour.

## How a client talks to the node

1. **Grant.** Your server calls `POST {TICKERALL_API_URL}/v1/node/grant` with the TickerAll API
   key and gets a short-lived grant (60 to 300 s). Every node call except health carries it
   (`Authorization: Bearer <grant>`). Renew at about half its lifetime. The API key stays on
   your server; only grants reach the node.
2. **Session.** `POST /v1/sessions` (gRPC `CreateSession`) with `account`, `password`, `server`
   (the server name exactly as the MT5 app shows it). `host`/`port` are optional: the node
   finds the broker's addresses from the server name. Open each account once and reuse the
   `session_id`.
3. **Read and stream.** Account, positions, history, candles over HTTP or gRPC; live ticks and
   account events over gRPC streams (`StreamTicks`, `StreamEvents`). Long streams are kept
   alive with `SessionService.RenewStreamGrant` on a separate channel (see `docs/api.md`).
4. **Close** the session when done. A node restart closes all sessions; reopen them.

## Rules that matter

- **Never retry a failed `CreateSession` in a loop.** A failure is usually a wrong password,
  and brokers count failed logins against the account. Surface the error to the user.
- **Trading runs on demo accounts only.** The node currently refuses trades on accounts the
  broker does not report as demo (`account_type` `"Demo"`). Check `account_type` before any
  trade code path, use the smallest volume, and close what you open. Never write code that
  trades a real account on the user's behalf without their explicit instruction, and never run
  trading code (`DEMO_TRADE=1`, the benchmark's `BENCH_TRADES`) yourself unless the user asks.
- **Let the node enforce limits.** Request a `readOnly: true` grant for anything that does not
  trade, and set `maxLots` when it does; the node refuses what the grant does not allow (the
  bot skeleton does this).
- **Secrets stay out of code and git.** Broker passwords, the API key and the node token come
  from the environment or a secret store, never from source files, examples, logs or commits.
  The examples never print them; keep it that way.
- **An API key is a production credential on every environment.** Staging and production
  share API keys, so treat a key used against staging as able to read and trade production
  accounts.
- **Plaintext on loopback only.** Publish the node's ports on `127.0.0.1`, or configure TLS
  (`docs/production.md`). Never suggest publishing a plaintext port on a public interface.
- **`null` is not `0`.** A `null` (HTTP) or absent (gRPC `optional`) field has not been
  received yet; `0` is a real zero (an unfunded account has balance `0`). Never treat them as
  the same.

## Environments

Production is the default: leave `TICKERALL_API_URL` unset and use the production installer
(`https://tickerall.com/install-node`) and image (`registry.tickerall.com/tickerall/node`).
Staging is for evaluation only. To use it, set `TICKERALL_API_URL` to
`https://api.staging.tickerall.com` in the examples and use the staging installer
(`https://staging.tickerall.com/install-node`). A node started by hand or with compose on
staging also needs the staging image (`registry.staging.tickerall.com/tickerall/node`) and
`TICKERALL_API_URL=https://api.staging.tickerall.com` on the node itself, including on
`login`; otherwise it exits with code 3 (see the comments in `examples/docker/compose.yml`).
A node, its token and its grants all belong to one environment.

## Running the examples

All examples read the same environment (full table in the README):

```sh
export TICKERALL_API_KEY=...                                  # TickerAll API key
# export TICKERALL_API_URL=https://api.staging.tickerall.com  # staging only
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...          # broker account
export SYMBOL=EURUSD                                          # optional
```

| Example | Setup | Run |
|---|---|---|
| curl | none | `cd examples/curl && sh quickstart.sh` |
| Python | `python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt`, then generate the stubs (command in `examples/python/README.md`) | `python quickstart.py` |
| TypeScript | `npm install` (Node.js 18+; the proto loads at run time) | `npm start` |
| Go | Go 1.22+; stubs are checked in under `gen/` | `go run .` |
| Rust | current stable toolchain; `build.rs` compiles the proto | `cargo run --release` |
| Benchmark, Python | as for Python, in `examples/benchmark/python` (stubs: `-I ../../../proto`) | `python bench.py` |
| Benchmark, Go | Go 1.22+; uses `examples/go/gen` through a `replace` in its `go.mod` | `go run .` |

In the gRPC quickstarts, `PRINT_TICKS=all` prints every streamed tick (default: the first 3)
and `STREAM_SECONDS` sets how long they stream. `DEMO_TRADE=1` adds a small open-and-close trade (demo accounts
only). Recipes: `python <recipe>.py` or `npm run <recipe>` in `examples/recipes/<language>`
(settings in `examples/recipes/README.md`). Benchmark: `BENCH=baseline,unary,ticks,open,trade` picks
the measurements (default `unary,ticks`); trades run only with `BENCH_TRADES=N` on a demo account
(settings in `examples/benchmark/README.md`). A running node is needed:
`curl -s http://127.0.0.1:8080/healthz` returns `{"status":"ok",...}` when it is ready.

## Changing this repository

- Keep examples small, env-driven and consistent: the same variable names, the same grant
  and session flow, and the same output style across languages. A behaviour added to one
  quickstart belongs in the others; recipes share their helper rather than repeating it.
- Long-running code that trades (the recipes, the bot skeleton, the benchmark) checks
  `account_type == "Demo"` immediately before each open, modify and close, cleans up what it
  opened on Ctrl-C/SIGTERM, and never closes a position it did not open. The quickstarts check
  once, then open and close straight away. Long-running containers must not restart into a
  failed login (see `examples/compose-app`).
- `proto/tickerall/node/v1/node.proto` must stay identical to the contract the node serves.
  The Go stubs under `examples/go/gen/` are the only generated code checked in: regenerate
  them with `examples/go/generate.sh` after a proto change (the Go benchmark imports them
  too). Python generates its stubs at setup; TypeScript and Rust compile the proto at run or
  build time.
- Update `README.md` and `docs/api.md` in the same change as any example or contract change.
- Check before committing:
  - `sh -n examples/curl/*.sh`
  - `python -m py_compile examples/python/*.py examples/recipes/python/*.py examples/bot-skeleton/*.py examples/compose-app/app/*.py examples/benchmark/python/*.py`
  - after `npm install`, `npx tsc --noEmit` in `examples/typescript` and
    `examples/recipes/typescript`
  - `docker compose config -q` in `examples/docker` and `examples/compose-app`
  - `go vet ./...` and `gofmt -l .` in `examples/go` and `examples/benchmark/go`
  - `cargo build` in `examples/rust`
- Don't commit generated build output (`.venv/`, `node_modules/`, `target/`, the
  `package-lock.json` files `npm install` creates, generated Python stubs) or anything holding
  credentials.
