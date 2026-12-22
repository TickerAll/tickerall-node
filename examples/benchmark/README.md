# Benchmark (Python, Go)

Measures how fast your node answers, in milliseconds: unary calls, live tick delivery, opening
a session and, only if you ask for it on a demo account, trades. Run it on the machine where
your app will run, against your own node, to see the latency your app will get.

Two implementations with the same settings and output:

| Folder | Client | Transports |
|---|---|---|
| [`python/`](python) | `grpcio` | gRPC, and HTTP for the same calls, so the two can be compared |
| [`go/`](go) | `grpc-go`, low client overhead | gRPC (HTTP only for the baseline) |

**It is careful by default.** It requests a read-only grant unless you benchmark trades, reuses
the session your node already holds for the account (no new login), opens at most one session
otherwise and never retries a failed login, and caps unary calls at 50 per second (warm-up
included). `GetCandles` gets only a few slow calls, and none on a reused session unless you ask
(see [Settings](#settings)). Trades run only with `BENCH=trade BENCH_TRADES=N`, only on an
account the broker reports as `Demo`, and close everything they opened, also on Ctrl-C; a
second Ctrl-C does not cut that cleanup short.

Which measurements trade:

| `BENCH=` | Measures | Trades? |
|---|---|---|
| `baseline` | Health round trip: the transport only. Opens no session | No |
| `unary` | Reads: account, positions, ticks, symbols, history, and candles on a session it opened | No |
| `ticks` | Tick delivery latency, ticks per second | No |
| `open` | Time for a session to become warm: one login, measured once | No |
| `trade` | Open and close round trip | **Yes**: demo accounts only, and only with `BENCH_TRADES=N` |

The default (`unary,ticks`) never trades. Without `BENCH_TRADES` the benchmark requests a
read-only grant, so the node refuses any trade call, and `BENCH=trade` alone skips without
opening a session. Everything except trades:

```sh
BENCH=baseline,open,unary,ticks python bench.py      # Python
BENCH=baseline,open,unary,ticks go run .             # Go
```

## Run

Both need a running node (`curl -s http://127.0.0.1:8080/healthz`) and the usual settings:

```sh
export TICKERALL_API_KEY=...            # your TickerAll API key
# export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging only
export MT5_LOGIN=... MT5_PASSWORD=... MT5_SERVER=...   # MT5_HOST/MT5_PORT optional
export SYMBOL=EURUSD                    # optional; SYMBOLS=EURUSD,GBPUSD for the tick stream
```

Python 3.9 or newer:

```sh
cd examples/benchmark/python
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m grpc_tools.protoc -I ../../../proto --python_out=. --grpc_python_out=. \
  tickerall/node/v1/node.proto

python bench.py                                      # unary + ticks (the default)
BENCH=baseline python bench.py                       # transport only: opens no session
BENCH=baseline,open,unary,ticks BENCH_OUT=run1.json python bench.py
BENCH=trade BENCH_TRADES=3 python bench.py           # optional: trades, demo accounts only
```

Go 1.26 or newer; Go 1.21+ downloads it automatically (it uses the generated client of the [Go quickstart](../go), `../../go/gen`):

```sh
cd examples/benchmark/go
go run .                                             # the same settings as above
BENCH=baseline,open,unary,ticks BENCH_OUT=run1.csv go run .
BENCH=trade BENCH_TRADES=3 go run .                  # optional: trades, demo accounts only
```

Type each `BENCH=... python bench.py` / `BENCH=... go run .` as **one line**: settings on a
line of their own set nothing for the next command, so the run silently falls back to the
defaults (and a trade run does not trade). If you `export` them instead, `unset BENCH
BENCH_TRADES` afterwards, so later runs do not trade.

To compare runs, keep the session open between them with `BENCH_KEEP_SESSION=1`: the next run
reuses it instead of logging in again.

## Settings

The usual example settings apply (`TICKERALL_API_KEY`, `TICKERALL_API_URL`, `MT5_LOGIN`,
`MT5_PASSWORD`, `MT5_SERVER`, `MT5_HOST`, `MT5_PORT`, `NODE_GRPC_ADDR`, `NODE_URL`,
`NODE_GRPC_CA`, `SYMBOL`, `GRANT_TTL_SECONDS`; see the [README](../../README.md#examples)), plus:

| Variable | Default | Meaning |
|---|---|---|
| `BENCH` | `unary,ticks` | Comma-separated: `baseline`, `unary`, `ticks`, `open`, `trade` |
| `BENCH_ITERATIONS` | `200` | Timed calls per unary call |
| `BENCH_WARMUP` | `20` | Untimed calls before them |
| `BENCH_CONCURRENCY` | `1` | Calls in flight at once (threads in Python, goroutines in Go) |
| `BENCH_RATE` | `50` | At most this many calls per second, over all workers; `0` = no cap |
| `BENCH_CANDLE_ITERATIONS` | `10` | Timed `GetCandles` calls, after 1 warm-up call (at most 40, one at a time, at most 2 per second). See [Candles and the history allowance](#candles-and-the-history-allowance) |
| `BENCH_SECONDS` | `30` | How long to stream ticks |
| `SYMBOLS` | `SYMBOL` | Symbols to stream, comma-separated |
| `BENCH_TRADES` | `0` | With `BENCH=trade`: open-and-close rounds (at most 20). `0` = no trades |
| `BENCH_VOLUME` | `0.01` | Volume of each trade, also the grant's `maxLots`. Raise it if your broker's minimum is higher |
| `BENCH_KEEP_SESSION` | unset | `1` leaves a session this run opened open, for the next run |
| `BENCH_OUT` | unset | Write the results to this file: JSON, or CSV when the name ends in `.csv` |

`NODE_URL` (default `http://127.0.0.1:8080`) is the node's HTTP address. When it is `https://`,
the CA in `NODE_GRPC_CA` is used for HTTP too. Every run, `BENCH=baseline` included, needs the
API key and the `MT5_*` settings: the benchmark requests a grant for the account at the start.

### Candles and the history allowance

Each `GetCandles` call reads history from the broker, and a session has a limited history
allowance. Once it is used up, `GetCandles` fails with `HISTORY_BUDGET_EXHAUSTED` until the
session is reopened (live prices and trading are not affected), and the benchmark stops that
row. So:

- On a session the benchmark opened itself, it makes 1 warm-up and `BENCH_CANDLE_ITERATIONS`
  timed calls per transport: Go makes 11 by default, Python 22 (gRPC and HTTP), and at most 41
  and 82.
- On a session it reused (one your app holds), it skips `GetCandles` and says so, because the
  calls would spend your app's allowance. Set `BENCH_CANDLE_ITERATIONS` explicitly to run them
  anyway.

## What the numbers mean

Every table has the same columns: `n` samples, `err` failed calls, then `min`, `p50` (median),
`p90`, `p99`, `max` and `mean` in milliseconds, and `per s`, the completed calls (or ticks) per
second. Latency is measured with a monotonic clock around the call alone, including the
client's own encoding and decoding, and shown to 0.01 ms (the JSON/CSV files keep 0.001 ms).
Percentiles interpolate between the nearest samples, so with 200 samples the p99 sits between
the third and second slowest.

| Measurement | What is timed |
|---|---|
| `baseline` | `Health.Check` (gRPC) and `GET /healthz` (HTTP): no grant check, no broker. This is the cost of the transport and your client. Subtract it from a unary call to see the node's own work. Shown at the top of the unary table, or alone with `BENCH=baseline`. |
| `unary` | `GetAccount`, `ListPositions`, `GetTicks` (after `Subscribe` of `SYMBOL`), `ListSymbols`, `ListHistoryDeals`: the node answers these from the state it keeps for the session, so they are local work. `GetCandles` (M1, the last 30 minutes) asks the broker for history, so it includes the round trip to the broker. Python runs each call over gRPC and over HTTP (`GET /v1/sessions/{id}/...`); for `GetAccount` that is `GET /v1/sessions/{id}`, which returns the whole session info, account included, so it carries a little more. |
| `ticks` | `StreamTicks` on `SYMBOLS` for `BENCH_SECONDS`. **delivery** = this machine's clock when the tick arrives minus the tick's `node_time_ms` (when the node saw the quote change): how long the node and the stream took to hand you a tick. **inter-arrival** = time between consecutive ticks; `per s` = ticks per second. The first tick of each symbol is the current quote, possibly old, so it is left out of delivery. The grant is renewed in place, so long runs work. |
| `open` | One `CreateSession`, from the call until the reply that says the session is warm (connected, logged in, account and history loaded). Timed once per run, only when the node did not already hold a session for the account; otherwise it says `session reused, not measured`. A failed login stops the benchmark; it is never retried, because brokers count failed logins. |
| `trade` | `BENCH_TRADES` rounds of: check `account_type == "Demo"`, `OpenMarket` (buy `BENCH_VOLUME` of `SYMBOL`), check Demo again, `ClosePosition`; one round per second at most. Each is timed from the call to the reply, which comes after the broker executed the order. The table lists the retcodes (10009 = done). Positions that were open before are never touched; Ctrl-C or SIGTERM ends the current round and closes what this run opened. If an `OpenMarket` reply is lost (a timeout), the cleanup looks for the position it made: one that was not there before, with the same symbol, side and volume and no SL/TP. An identical position opened by another app in those few seconds could be taken for it. |

**Delivery needs one clock.** The delivery number compares two clocks: the node's and this
machine's. It is valid when both run on the same machine, or when both machines keep time with
NTP (and then it includes their remaining offset). `node_time_ms` is in whole milliseconds, so
values within 1 ms are rounding. The output counts negative values; anything below -1 ms means
the clocks disagree and the delivery numbers are not valid.

## What affects the numbers

- **Same machine or not.** On the node's own machine the transport costs a fraction of a
  millisecond. From another machine every call adds the network round trip; compare the
  baseline rows to see it.
- **TLS.** A node reached from other machines serves TLS, which adds encryption to every call
  and a handshake to every new connection. The benchmark keeps its connections open, so only
  the per-call part shows.
- **The client.** Python's gRPC client (`grpcio`) adds about 0.3 ms per call over Python's
  HTTP client, so in Python HTTP comes out faster than gRPC; the node answers both in about the
  same time. In Go, gRPC and HTTP are within about 0.1 ms of each other. Compare the baseline
  rows of the two implementations before comparing anything else.
- **The rate cap.** At 50 calls per second the machine sits idle between calls, and each call
  pays to wake it (CPU power saving, scheduling). Back to back (`BENCH_RATE=0`) the same call is
  often several times faster. In the sample below Go's `Health.Check` took 0.55 ms (p50) at
  50/s; a separate run of 1,000 calls on the same machine gave 0.48 ms at 50/s and 0.16 ms back
  to back. Pick the setting that matches how your app calls the node.
- **Concurrency.** More calls in flight raise `per s` until the client or the node's machine
  runs out of CPU; past that point latency grows. `HealthService.Check` is limited to 4 calls in
  flight per connection, so the baseline uses at most 4 workers for it.
- **Distance to the broker.** `open`, `trade` and `GetCandles` wait for the broker's trade
  server, so they mostly measure the network between the node and the broker, and the broker
  itself. Run the node close to your broker's servers to bring them down.
- **Market hours.** Ticks come only when prices change: a closed or quiet market gives few
  ticks and long gaps. Inter-arrival and ticks per second describe the market, not the node;
  delivery is the number that describes the node. Benchmark ticks while the market is open
  (crypto symbols trade at weekends on brokers that offer them).
- **Load on either machine.** Other work on the node's machine or the client's shows up in p99
  and max first.

## Output files

`BENCH_OUT=run.json` writes `timestamp` (UTC), `environment` (client and version, operating
system, CPU architecture and count, `node_version` and features from the health check, the gRPC
and HTTP addresses, TLS on or off for each, concurrency, iterations, warm-up, rate cap, symbols,
server name, the measurements run) and `results`, one object per table row with the fields above (`null` where nothing was
measured). `BENCH_OUT=run.csv` writes one row per result with the main environment fields in
each row. Neither file holds the login, password, API key or grant.

## Sample output

From one run on a cloud machine (12 vCPUs), node and benchmark on the same machine,
plaintext on loopback, a demo account on a broker trial server about 35 ms away, crypto symbols
on a weekday. The node was an optimized build (release compiler settings, debug assertions on);
the image you install is a release build. Your numbers will differ; the shape is what to look
at.

Python, a fresh run (`BENCH=baseline,open,unary,ticks BENCH_KEEP_SESSION=1`):

```
Node 0.1.0 at 127.0.0.1:8081 (gRPC, plaintext) and http://127.0.0.1:8080 (HTTP); 200 calls after 20 warm-up, concurrency 1, at most 50/s
Opened session for 12345678 (warm=True)

open (one CreateSession, timed once; never retried)
call                   transport       n  err      min      p50      p90      p99      max     mean    per s
CreateSession -> warm  grpc            1    0  1849.78  1849.78  1849.78  1849.78  1849.78  1849.78        -
  warm=True
(milliseconds; per s = completed calls or ticks per second)

unary (GetCandles: 10 calls of M1 x 0.5 h, at most 2/s)
call                                 transport       n  err      min      p50      p90      p99      max     mean    per s
Health.Check                         grpc          200    0     0.69     0.88     1.06     2.09     4.23     0.94     50.0
GET /healthz                         http          200    0     0.37     0.48     0.57     1.04     2.36     0.50     50.0
GetAccount                           grpc          200    0     0.64     0.88     1.05     2.72     4.96     0.96     50.0
GET /v1/sessions/{id}                http          200    0     0.42     0.58     0.86     1.48     3.30     0.65     50.0
ListPositions                        grpc          200    0     0.63     0.85     1.06     3.70     4.47     0.97     50.0
GET /v1/sessions/{id}/positions      http          200    0     0.38     0.50     0.58     1.77     2.14     0.53     50.0
GetTicks                             grpc          200    0     0.59     0.82     1.11     5.21     6.23     0.97     50.0
GET /v1/sessions/{id}/ticks          http          200    0     0.41     0.55     0.67     1.44     3.31     0.59     50.0
ListSymbols                          grpc          200    0     0.70     0.96     1.20     3.63     7.13     1.07     50.0
GET /v1/sessions/{id}/symbols        http          200    0     0.41     0.59     0.74     1.12     1.29     0.62     50.0
ListHistoryDeals                     grpc          200    0     0.74     1.08     1.63     4.05     4.41     1.21     50.0
GET /v1/sessions/{id}/history/deals  http          200    0     0.65     0.86     1.00     1.20     1.68     0.87     50.0
GetCandles                           grpc           10    0    32.55    37.25    38.92    42.05    42.40    37.34      2.0
GET /v1/sessions/{id}/candles        http           10    0    30.53    36.31    38.71    38.98    39.01    35.59      2.0
(milliseconds; per s = completed calls or ticks per second)

Streaming BTCUSD, ETHUSD for 30 s ...

ticks (StreamTicks)
call                               transport       n  err      min      p50      p90      p99      max     mean    per s
delivery (receive - node_time_ms)  grpc           99    0     0.36     1.00     1.43     2.92     3.87     1.07        -
  BTCUSD 82, ETHUSD 19; ended: time up
inter-arrival                      grpc          100    0     0.11   111.19   979.45  1080.16  1168.35   290.50      3.4
(milliseconds; per s = completed calls or ticks per second)
same clock assumed: valid only on the node's machine or with NTP on both; node_time_ms is whole ms, so values within 1 ms are rounding
Left session s... open (BENCH_KEEP_SESSION=1)
```

Go, the same machine, reusing that session (`BENCH=baseline,open,unary,ticks
BENCH_CANDLE_ITERATIONS=10`, then `BENCH=trade BENCH_TRADES=3`):

```
unary (GetCandles: 10 calls of M1 x 0.5 h, at most 2/s)
call              transport       n  err      min      p50      p90      p99      max     mean    per s
Health.Check      grpc          200    0     0.41     0.55     0.75     2.91     6.21     0.65     50.0
GET /healthz      http          200    0     0.28     0.44     0.72     3.23     3.37     0.54     50.0
GetAccount        grpc          200    0     0.40     0.55     0.71     2.23     2.80     0.61     50.0
ListPositions     grpc          200    0     0.37     0.56     0.85     2.42     3.77     0.66     50.0
GetTicks          grpc          200    0     0.39     0.52     0.64     2.08     2.26     0.57     50.0
ListSymbols       grpc          200    0     0.43     0.67     0.88     2.19     5.57     0.76     50.0
ListHistoryDeals  grpc          200    0     0.48     0.65     0.81     1.96     2.54     0.70     50.0
GetCandles        grpc           10    0    31.65    36.79    38.48    38.87    38.91    36.53      2.0

Streaming BTCUSD, ETHUSD for 30 s ...

ticks (StreamTicks)
call                               transport       n  err      min      p50      p90      p99      max     mean    per s
delivery (receive - node_time_ms)  grpc          120    0     0.21     0.73     1.09     2.23     2.46     0.77        -
  BTCUSD 97, ETHUSD 25; ended: time up
inter-arrival                      grpc          121    0     0.00    64.08   843.28  1110.60  1173.80   246.15      4.1

Trading 3 x 0.01 BTCUSD (demo only) ...
  account_type "Demo" (checked again before every open and close)
  trade 1: ticket 123456789 open 172.94 ms (retcode 10009), close 191.86 ms (retcode 10009)
  trade 2: ticket 123456790 open 185.86 ms (retcode 10009), close 205.18 ms (retcode 10009)
  trade 3: ticket 123456791 open 141.45 ms (retcode 10009), close 196.83 ms (retcode 10009)

trade (round trip to the broker)
call           transport       n  err      min      p50      p90      p99      max     mean    per s
OpenMarket     grpc            3    0   141.45   172.94   183.27   185.60   185.85   166.75        -
  retcodes: 10009 x3
ClosePosition  grpc            3    0   191.87   196.82   203.51   205.01   205.18   197.96        -
  retcodes: 10009 x3
positions opened by this run: 3, still listed: 0 (the account lists 0 open position(s))
```

Reading it: the node's own work on a local read is a fraction of a millisecond (a unary call
minus the baseline); a tick reaches the app within about 1 ms of the node seeing it; candles,
session open and trades are dominated by the trip to the broker.
