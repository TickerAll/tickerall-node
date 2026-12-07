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

## Run

Both need a running node (`curl -s http://127.0.0.1:8080/healthz`) and the usual settings:

```sh
export TICKERALL_API_KEY=...            # your TickerAll API key
export TICKERALL_API_URL=https://api.staging.tickerall.com   # staging (early access) only; omit for production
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
BENCH=open,unary,ticks BENCH_OUT=run1.json python bench.py
BENCH=trade BENCH_TRADES=5 python bench.py           # demo accounts only
```

Go 1.22 or newer (it uses the generated client of the [Go quickstart](../go), `../../go/gen`):

```sh
cd examples/benchmark/go
go run .                                             # the same settings as above
BENCH=open,unary,ticks BENCH_OUT=run1.csv go run .
```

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
- **The client.** Python's gRPC client adds more per call than Go's, and the Python HTTP client
  can come out faster than its gRPC one. Compare the baseline rows of the two implementations
  before comparing anything else.
- **The rate cap.** At 50 calls per second the machine sits idle between calls, and each call
  pays to wake it (CPU power saving, scheduling). Back to back (`BENCH_RATE=0`) the same call is
  often twice as fast. On a small cloud machine, Go's `Health.Check` took 1.2 ms (p50) at 50/s
  and 0.6 ms back to back. Pick the setting that matches how your app calls the node.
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

From one run on a small cloud machine, node and benchmark on the same machine, plaintext on
loopback, a demo account on a broker trial server about 35 ms away, crypto symbols on a
weekday. Your numbers will differ; the shape is what to look at.

Python, a fresh run (`BENCH=open,unary,ticks`):

```
Node 0.1.0 at 127.0.0.1:8081 (gRPC, plaintext) and http://127.0.0.1:8080 (HTTP); 200 calls after 20 warm-up, concurrency 1, at most 50/s
Opened session for 12345678 (warm=True)

open (one CreateSession, timed once; never retried)
call                   transport       n  err      min      p50      p90      p99      max     mean    per s
CreateSession -> warm  grpc            1    0  1991.05  1991.05  1991.05  1991.05  1991.05  1991.05        -
  warm=True
(milliseconds; per s = completed calls or ticks per second)

unary (GetCandles: 10 calls of M1 x 0.5 h, at most 2/s)
call                                 transport       n  err      min      p50      p90      p99      max     mean    per s
Health.Check                         grpc          200    0     1.30     1.72     2.01     3.50     5.71     1.79     50.2
GET /healthz                         http          200    0     0.69     0.85     1.11     2.06     2.64     0.92     50.2
GetAccount                           grpc          200    0     1.25     1.65     1.95     2.72     6.69     1.71     50.2
GET /v1/sessions/{id}                http          200    0     0.95     1.15     1.43     1.99     2.66     1.22     50.2
ListPositions                        grpc          200    0     0.91     1.67     1.94     3.40     3.54     1.74     50.2
GET /v1/sessions/{id}/positions      http          200    0     0.90     1.12     1.32     2.27     2.88     1.17     50.2
GetTicks                             grpc          200    0     1.22     1.82     2.11     6.17     6.44     1.96     50.2
GET /v1/sessions/{id}/ticks          http          200    0     0.84     1.02     1.18     2.08     2.73     1.06     50.2
ListSymbols                          grpc          200    0     1.27     1.87     2.21     3.96     5.65     2.00     50.2
GET /v1/sessions/{id}/symbols        http          200    0     0.99     1.44     1.86     2.94     4.21     1.48     50.2
ListHistoryDeals                     grpc          200    0     1.58     2.22     2.55     3.74     5.52     2.30     50.2
GET /v1/sessions/{id}/history/deals  http          200    0     1.92     2.67     3.22     5.63     6.67     2.78     50.2
GetCandles                           grpc           10    0    32.82    40.32    42.59    51.88    52.91    40.67      2.2
GET /v1/sessions/{id}/candles        http           10    0    32.78    38.45    42.10    51.21    52.22    39.72      2.2
(milliseconds; per s = completed calls or ticks per second)

Streaming BTCUSD, ETHUSD for 30 s ...

ticks (StreamTicks)
call                               transport       n  err      min      p50      p90      p99      max     mean    per s
delivery (receive - node_time_ms)  grpc          167    0     0.63     1.26     1.69     2.69     3.47     1.28        -
  BTCUSD 128, ETHUSD 41; ended: time up
inter-arrival                      grpc          168    0     0.11    49.14   571.19  1020.59  1131.66   176.02      5.6
(milliseconds; per s = completed calls or ticks per second)
same clock assumed: valid only on the node's machine or with NTP on both; node_time_ms is whole ms, so values within 1 ms are rounding
Closed session s...
```

Go, the same machine and account (`BENCH=open,unary,ticks`, then `BENCH=trade BENCH_TRADES=1`):

```
unary (GetCandles: 10 calls of M1 x 0.5 h, at most 2/s)
call              transport       n  err      min      p50      p90      p99      max     mean    per s
Health.Check      grpc          200    0     0.80     1.22     1.48     3.05     6.55     1.30     50.2
GET /healthz      http          200    0     0.42     0.73     0.84     1.71     2.80     0.77     50.2
GetAccount        grpc          200    0     0.65     1.35     1.87     4.69     5.86     1.51     50.2
ListPositions     grpc          200    0     0.70     1.40     1.60     3.48     5.93     1.47     50.2
GetTicks          grpc          200    0     0.62     1.34     1.56     2.46     5.11     1.40     50.2
ListSymbols       grpc          200    0     0.84     1.51     1.73     2.92     5.05     1.56     50.2
ListHistoryDeals  grpc          200    0     1.07     1.58     1.80     3.21     3.37     1.64     50.2
GetCandles        grpc           10    0    34.26    41.42    51.05    54.53    54.91    43.05      2.2

ticks (StreamTicks)
call                               transport       n  err      min      p50      p90      p99      max     mean    per s
delivery (receive - node_time_ms)  grpc          156    0     0.45     1.00     1.46     4.14     5.46     1.11        -
  BTCUSD 128, ETHUSD 30; ended: time up
inter-arrival                      grpc          157    0     0.00    50.24   614.71  1015.52  1088.36   190.90      5.3

Trading 1 x 0.01 BTCUSD (demo only) ...
  account_type "Demo" (checked again before every open and close)
  trade 1: ticket 123456789 open 204.21 ms (retcode 10009), close 169.05 ms (retcode 10009)

trade (round trip to the broker)
call           transport       n  err      min      p50      p90      p99      max     mean    per s
OpenMarket     grpc            1    0   204.21   204.21   204.21   204.21   204.21   204.21        -
  retcodes: 10009 x1
ClosePosition  grpc            1    0   169.05   169.05   169.05   169.05   169.05   169.05        -
  retcodes: 10009 x1
positions opened by this run: 1, still listed: 0 (the account lists 0 open position(s))
```

Reading it: the node's own work on a local read is well under a millisecond (a unary call
minus the baseline); a tick reaches the app about 1 ms after the node sees it; candles, session
open and trades are dominated by the trip to the broker.
