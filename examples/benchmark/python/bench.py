"""Benchmark a TickerAll Node: latency in milliseconds of unary calls (gRPC and HTTP), live
tick delivery, opening a session and (demo accounts only, opt-in) trades.

    BENCH=unary,ticks python bench.py

See README.md in this folder for what each number means and what affects it.
"""

import csv
import http.client
import json
import os
import platform
import signal
import ssl
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import grpc
from google.rpc import error_details_pb2
from grpc_status import rpc_status

from tickerall.node.v1 import node_pb2 as pb
from tickerall.node.v1 import node_pb2_grpc as rpc


def env(name, default=None):
    value = os.environ.get(name, "")
    if value:
        return value
    if default is None:
        sys.exit(f"{name} is required")
    return default


def number(name, default, kind=int, lo=0, hi=None):
    """A numeric setting: refused if it is not a number or below `lo`, capped at `hi`."""
    try:
        value = kind(env(name, default))
    except ValueError:
        sys.exit(f"{name} must be a number")
    if value < lo:
        sys.exit(f"{name} must be at least {lo}")
    return min(value, hi) if hi is not None else value


API_URL = env("TICKERALL_API_URL", "https://api.tickerall.com").rstrip("/")
API_KEY = env("TICKERALL_API_KEY")
NODE = env("NODE_GRPC_ADDR", "127.0.0.1:8081")
NODE_URL = env("NODE_URL", "http://127.0.0.1:8080").rstrip("/")
NODE_CA = os.environ.get("NODE_GRPC_CA", "")
LOGIN = number("MT5_LOGIN", None, lo=1)
PASSWORD = env("MT5_PASSWORD")
SERVER = env("MT5_SERVER")
HOST = os.environ.get("MT5_HOST", "")  # optional: pin one trade server
PORT = number("MT5_PORT", "443", lo=1, hi=65535)
SYMBOL = env("SYMBOL", "EURUSD")
SYMBOLS = [s.strip() for s in env("SYMBOLS", SYMBOL).split(",") if s.strip()]
GRANT_TTL = max(60, number("GRANT_TTL_SECONDS", "300", hi=300))  # grants live 60 to 300 s
ACCOUNT_REF = f"{SERVER.lower()}/{LOGIN}"

MEASUREMENTS = ("baseline", "unary", "ticks", "open", "trade")
BENCH = [b.strip() for b in env("BENCH", "unary,ticks").split(",") if b.strip()]
ITERATIONS = number("BENCH_ITERATIONS", "200")
WARMUP = number("BENCH_WARMUP", "20")
CONCURRENCY = number("BENCH_CONCURRENCY", "1", lo=1)
RATE = number("BENCH_RATE", "50", float)  # calls per second over all workers; 0 = no cap
SECONDS = number("BENCH_SECONDS", "30", float)
CANDLES_SET = bool(os.environ.get("BENCH_CANDLE_ITERATIONS"))  # also run them on a reused session
CANDLE_ITERATIONS = number("BENCH_CANDLE_ITERATIONS", "10", hi=40)
TRADES = number("BENCH_TRADES", "0", hi=20)  # 0 = no trades
VOLUME = number("BENCH_VOLUME", "0.01", float)
KEEP_SESSION = os.environ.get("BENCH_KEEP_SESSION") == "1"
OUT = os.environ.get("BENCH_OUT", "")
TRADING = "trade" in BENCH and TRADES > 0

# GetCandles reads history from the broker, and a session has a limited history allowance
# (HISTORY_BUDGET_EXHAUSTED), so candles get a few slow calls of their own.
CANDLE_TIMEFRAME, CANDLE_HOURS, CANDLE_RATE = "M1", 0.5, 2.0
# The node serves at most 4 Health.Check calls in flight per connection.
HEALTH_MAX_CONCURRENCY = 4

# Set by Ctrl-C or SIGTERM: measurements stop at the next call, cleanup still runs.
STOP = threading.Event()


def on_signal(signum, frame):
    # Set the flag first, and write with os.write: print() here could interrupt a print() in
    # progress and fail with "reentrant call".
    first = not STOP.is_set()
    STOP.set()
    if first:
        try:
            os.write(sys.stdout.fileno(), b"\nstopping\n")
        except OSError:
            pass


def opt(msg, field):
    """An optional proto field, or None when the node has not received it (0 is a real 0)."""
    return getattr(msg, field) if msg.HasField(field) else None


def error_code(e):
    """The API error code of a failed call: the x-tickerall-error-code header, else the
    google.rpc.ErrorInfo reason in the status details, else ''."""
    for key, value in e.trailing_metadata() or ():
        if key == "x-tickerall-error-code":
            return value
    try:
        status = rpc_status.from_call(e)
    except Exception:
        return ""
    for detail in status.details if status else ():
        info = error_details_pb2.ErrorInfo()
        if detail.Unpack(info):
            return info.reason
    return ""


def describe(e):
    if isinstance(e, grpc.RpcError):
        return f"{e.code().name} {error_code(e) or e.details()}"
    return str(e)


# ---- node grants and connection ------------------------------------------------------------

def request_grant():
    """A grant for this one account: read-only unless trades are benchmarked, capped at VOLUME."""
    body = {"accountRefs": [ACCOUNT_REF], "ttlSeconds": GRANT_TTL}
    body.update({"maxLots": VOLUME} if TRADING else {"readOnly": True})
    req = urllib.request.Request(
        f"{API_URL}/v1/node/grant", data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)["token"]


class Grant:
    """The current grant; replaced at half its lifetime and handed to every open stream through
    RenewStreamGrant on a connection of its own."""

    def __init__(self, renew_channel):
        self._lock = threading.Lock()
        self._token = request_grant()
        self._streams = set()
        self._stop = threading.Event()
        threading.Thread(target=self._keep_renewing, args=(renew_channel,), daemon=True).start()

    def token(self):
        with self._lock:
            return self._token

    def md(self):
        return (("authorization", f"Bearer {self.token()}"),)

    def _keep_renewing(self, renew_channel):
        """After a failure, retry every 5 s (up to 6 times) before waiting for the next round."""
        renewals = rpc.SessionServiceStub(renew_channel)
        delay, failures = max(1, GRANT_TTL / 2), 0
        while not self._stop.wait(delay):
            ok = True
            try:
                token = request_grant()
                with self._lock:
                    self._token = token
                    streams = list(self._streams)
                for stream_id in streams:
                    r = renewals.RenewStreamGrant(pb.RenewStreamGrantRequest(stream_id=stream_id),
                                                  metadata=self.md(), timeout=10)
                    print(f"  renewed stream {stream_id[:8]}..., valid until {opt(r, 'valid_until_unix')}", flush=True)
            except Exception as e:  # keep the old grant and try again soon
                print(f"  renew failed: {e}", file=sys.stderr)
                ok = False
            failures = 0 if ok else failures + 1
            delay = 5 if 0 < failures < 6 else max(1, GRANT_TTL / 2)

    def track(self, stream):
        stream_id = dict(stream.initial_metadata()).get("x-tickerall-stream-id")
        if stream_id:
            with self._lock:
                self._streams.add(stream_id)
        return stream_id

    def untrack(self, stream_id):
        with self._lock:
            self._streams.discard(stream_id)

    def stop(self):
        self._stop.set()


def open_channel(own_connection=False):
    # Renewals get a connection of their own (see docs/api.md, streams and grant renewal).
    options = [("grpc.use_local_subchannel_pool", 1)] if own_connection else []
    if NODE_CA:  # the node serves TLS
        with open(NODE_CA, "rb") as f:
            return grpc.secure_channel(NODE, grpc.ssl_channel_credentials(f.read()), options=options)
    return grpc.insecure_channel(NODE, options=options)  # loopback only


class Exhausted(Exception):
    """The session's history allowance is used up: stop calling GetCandles."""


class Http:
    """Keep-alive HTTP/1.1 to the node, one connection per worker thread, so a sample is one
    request and its JSON body, not a new TCP connection."""

    def __init__(self, grant):
        self.grant = grant
        u = urllib.parse.urlsplit(NODE_URL)
        self.tls = u.scheme == "https"
        self.host, self.port = u.hostname, u.port or (443 if self.tls else 80)
        self.local = threading.local()

    def _conn(self, fresh=False):
        c = getattr(self.local, "conn", None)
        if c is None or fresh:
            if c is not None:
                c.close()
            if self.tls:
                ctx = ssl.create_default_context(cafile=NODE_CA or None)
                c = http.client.HTTPSConnection(self.host, self.port, timeout=30, context=ctx)
            else:
                c = http.client.HTTPConnection(self.host, self.port, timeout=30)
            self.local.conn = c
        return c

    def get(self, path, grant=True):
        headers = {"Authorization": f"Bearer {self.grant.token()}"} if grant else {}
        for attempt in (0, 1):
            c = self._conn(fresh=attempt == 1)
            try:
                c.request("GET", path, headers=headers)
                resp = c.getresponse()
                body = resp.read()
                break
            except (http.client.HTTPException, ConnectionError) as e:
                if attempt == 1:  # the node closes idle keep-alive connections; one retry
                    raise RuntimeError(f"GET {path}: {e}")
        if resp.status == 409:
            raise Exhausted(f"HTTP 409 {body[:200].decode(errors='replace')}")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} {body[:200].decode(errors='replace')}")
        return json.loads(body)

    def close(self):
        c = getattr(self.local, "conn", None)
        if c is not None:
            c.close()


# ---- statistics and pacing ------------------------------------------------------------------

def percentile(ordered, p):
    """Linear interpolation between the closest ranks (ordered must be sorted)."""
    if len(ordered) == 1:
        return ordered[0]
    k = (len(ordered) - 1) * p / 100
    lo = int(k)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def summarize(measurement, call, transport, samples, errors=0, rate=None, note=""):
    """One result row: min/p50/p90/p99/max/mean in ms over the samples (3 decimals, i.e.
    microseconds), per_s with 2."""
    row = {"measurement": measurement, "call": call, "transport": transport, "n": len(samples), "errors": errors,
           "min_ms": None, "p50_ms": None, "p90_ms": None, "p99_ms": None, "max_ms": None, "mean_ms": None,
           "per_s": None if rate is None else round(rate, 2), "note": note}
    if samples:
        s = sorted(samples)
        stats = dict(min_ms=s[0], p50_ms=percentile(s, 50), p90_ms=percentile(s, 90),
                     p99_ms=percentile(s, 99), max_ms=s[-1], mean_ms=sum(s) / len(s))
        row.update({k: round(v, 3) for k, v in stats.items()})
    return row


class Pacer:
    """Spaces calls at most `rate` per second over all workers (0 = no cap)."""

    def __init__(self, rate):
        self.interval = 1 / rate if rate > 0 else 0
        self.next = time.perf_counter()
        self.lock = threading.Lock()

    def wait(self):
        """Wait for the next slot; False if Ctrl-C or SIGTERM came first (the wait ends at once)."""
        if self.interval:
            with self.lock:
                slot = max(self.next, time.perf_counter())
                self.next = slot + self.interval
            delay = slot - time.perf_counter()
            if delay > 0:
                STOP.wait(delay)
        return not STOP.is_set()


def measure(measurement, call, transport, fn, iterations, warmup, concurrency, rate):
    """Run fn `warmup` times (not counted), then `iterations` times on `concurrency` threads,
    all paced at `rate`/s. Latency is timed around fn alone with the monotonic clock."""
    if STOP.is_set():
        return summarize(measurement, call, transport, [], 0, None, "not run: stopped")
    pacer = Pacer(rate)
    for _ in range(warmup):
        if not pacer.wait():
            break
        try:
            fn()
        except Exhausted as e:
            return summarize(measurement, call, transport, [], 1, None, f"stopped: {e}")
        except Exception:
            pass
    errors, first_error, note = 0, "", ""
    samples, lock = [], threading.Lock()
    counter = iter(range(iterations))
    stop = threading.Event()

    def worker():
        nonlocal errors, first_error, note
        while not stop.is_set() and not STOP.is_set():
            with lock:
                if next(counter, None) is None:
                    return
            if not pacer.wait():
                return
            t0 = time.perf_counter_ns()
            try:
                fn()
            except Exhausted as e:
                with lock:
                    errors += 1
                    note = f"stopped: {e}"
                stop.set()
                return
            except Exception as e:
                with lock:
                    errors += 1
                    first_error = first_error or describe(e)
                continue
            ms = (time.perf_counter_ns() - t0) / 1e6
            with lock:
                samples.append(ms)

    started = time.perf_counter()
    threads = [threading.Thread(target=worker, daemon=True) for _ in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        while t.is_alive():
            t.join(0.2)  # short joins, so signals are handled
    elapsed = time.perf_counter() - started
    if first_error and not note:
        note = f"first error: {first_error}"
    return summarize(measurement, call, transport, samples, errors,
                     len(samples) / elapsed if elapsed > 0 else None, note)


# ---- output ----------------------------------------------------------------------------------

def fmt(v, width, digits=2):
    return f"{v:>{width}.{digits}f}" if isinstance(v, (int, float)) else f"{'-':>{width}}"


def print_table(title, rows):
    print(f"\n{title}")
    w = max([len(r["call"]) for r in rows] + [4]) + 2
    print(f"{'call':<{w}}{'transport':<11}{'n':>6}{'err':>5}{'min':>9}{'p50':>9}{'p90':>9}{'p99':>9}"
          f"{'max':>9}{'mean':>9}{'per s':>9}")
    for r in rows:
        print(f"{r['call']:<{w}}{r['transport']:<11}{r['n']:>6}{r['errors']:>5}"
              f"{fmt(r['min_ms'], 9)}{fmt(r['p50_ms'], 9)}{fmt(r['p90_ms'], 9)}"
              f"{fmt(r['p99_ms'], 9)}{fmt(r['max_ms'], 9)}{fmt(r['mean_ms'], 9)}"
              f"{fmt(r['per_s'], 9, 1)}")
        if r["note"]:
            print(f"  {r['note']}")
    print("(milliseconds; per s = completed calls or ticks per second)", flush=True)


def plain(v):
    """A number as JSON writes it the same in every language: 50.0 -> 50."""
    return int(v) if isinstance(v, float) and v.is_integer() else v


def csv_cell(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return f"{v:.3f}".rstrip("0").rstrip(".")
    return str(v)


def write_out(path, environment, rows, extra):
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if path.endswith(".csv"):
        cols = ["measurement", "call", "transport", "n", "errors", "min_ms", "p50_ms", "p90_ms", "p99_ms",
                "max_ms", "mean_ms", "per_s", "note"]
        env_cols = ["client", "node_version", "grpc_tls", "http_tls", "concurrency", "iterations", "rate"]
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["timestamp"] + cols + env_cols)
            for r in rows:
                w.writerow([stamp] + [csv_cell(r[c]) for c in cols] + [csv_cell(environment[c]) for c in env_cols])
    else:
        with open(path, "w") as f:
            json.dump({"timestamp": stamp, "environment": environment, "results": rows, **extra}, f, indent=2)
            f.write("\n")
    print(f"\nwrote {path}")


# ---- measurements ----------------------------------------------------------------------------

def baseline_rows(channel, web):
    """Health over both transports: no grant check, no broker, so this is transport + client cost."""
    health = rpc.HealthServiceStub(channel)
    return [
        measure("baseline", "Health.Check", "grpc", lambda: health.Check(pb.HealthCheckRequest(), timeout=5),
                ITERATIONS, WARMUP, min(CONCURRENCY, HEALTH_MAX_CONCURRENCY), RATE),
        measure("baseline", "GET /healthz", "http", lambda: web.get("/healthz", grant=False),
                ITERATIONS, WARMUP, CONCURRENCY, RATE),
    ]


def unary_rows(channel, web, grant, session_id, owned):
    ref = pb.SessionRef(session_id=session_id)
    md = grant.md
    accounts = rpc.AccountServiceStub(channel)
    quotes = rpc.QuoteServiceStub(channel)
    candles = rpc.CandleServiceStub(channel)
    history = rpc.HistoryServiceStub(channel)
    sub = quotes.Subscribe(pb.SubscribeRequest(session_id=session_id, symbol=SYMBOL), metadata=md(), timeout=10)
    if not sub.ok:
        print(f"Subscribe {SYMBOL}: {sub.detail}")
    candle_req = pb.GetCandlesRequest(session_id=session_id, symbol=SYMBOL, timeframe=CANDLE_TIMEFRAME, hours=CANDLE_HOURS)

    def get_candles():
        try:
            candles.GetCandles(candle_req, metadata=md(), timeout=30)
        except grpc.RpcError as e:
            if error_code(e) == "HISTORY_BUDGET_EXHAUSTED":
                raise Exhausted("HISTORY_BUDGET_EXHAUSTED")
            raise

    base = f"/v1/sessions/{session_id}"
    q = urllib.parse.urlencode({"symbol": SYMBOL, "timeframe": CANDLE_TIMEFRAME, "hours": CANDLE_HOURS})
    calls = [  # name, gRPC call, HTTP path
        ("GetAccount", lambda: accounts.GetAccount(ref, metadata=md(), timeout=10), base),
        ("ListPositions", lambda: accounts.ListPositions(ref, metadata=md(), timeout=10), f"{base}/positions"),
        ("GetTicks", lambda: quotes.GetTicks(ref, metadata=md(), timeout=10), f"{base}/ticks"),
        ("ListSymbols", lambda: quotes.ListSymbols(pb.ListSymbolsRequest(session_id=session_id), metadata=md(), timeout=10),
         f"{base}/symbols"),
        ("ListHistoryDeals", lambda: history.ListHistoryDeals(ref, metadata=md(), timeout=10), f"{base}/history/deals"),
        ("GetCandles", get_candles, f"{base}/candles?{q}"),
    ]
    rows = []
    for name, call, path in calls:
        if name == "GetCandles":
            if not owned and not CANDLES_SET:
                # A reused session is your app's: candles would spend its history allowance.
                rows.append(summarize("unary", name, "grpc", [], 0, None,
                                      "skipped on a reused session (it would spend the session's history "
                                      "allowance); set BENCH_CANDLE_ITERATIONS to run it"))
                continue
            n, warm, conc, rate = CANDLE_ITERATIONS, 1, 1, min(RATE, CANDLE_RATE) if RATE > 0 else CANDLE_RATE
        else:
            n, warm, conc, rate = ITERATIONS, WARMUP, CONCURRENCY, RATE
        rows.append(measure("unary", name, "grpc", call, n, warm, conc, rate))
        if rows[-1]["note"].startswith("stopped"):
            continue  # the HTTP run would fail the same way
        rows.append(measure("unary", f"GET {path.replace(session_id, '{id}').split('?')[0]}", "http",
                            lambda p=path: web.get(p), n, warm, conc, rate))
    return rows


def tick_rows(channel, grant, session_id):
    """StreamTicks for SECONDS (or until Ctrl-C). Delivery = this machine's wall clock at receipt
    minus the node's node_time_ms, so it is only meaningful when both clocks agree (same
    machine, or NTP)."""
    quotes = rpc.QuoteServiceStub(channel)
    stream = quotes.StreamTicks(pb.StreamTicksRequest(session_id=session_id, symbols=SYMBOLS), metadata=grant.md())
    stream_id = grant.track(stream)
    done = threading.Event()

    def end_stream():  # at the time limit, on Ctrl-C, or when the stream ends by itself
        deadline = time.monotonic() + SECONDS
        while not done.is_set() and not STOP.is_set() and time.monotonic() < deadline:
            done.wait(0.1)
        stream.cancel()

    threading.Thread(target=end_stream, daemon=True).start()
    delivery, gaps, per_symbol, seen = [], [], {}, set()
    last, started, ended = None, time.perf_counter(), "time up"
    try:
        for tick in stream:
            wall_ms = time.time_ns() / 1e6
            now = time.perf_counter()
            per_symbol[tick.symbol] = per_symbol.get(tick.symbol, 0) + 1
            if tick.symbol not in seen:
                seen.add(tick.symbol)  # the first tick of a symbol is its current quote, maybe old
            else:
                delivery.append(wall_ms - tick.node_time_ms)
            if last is not None:
                gaps.append((now - last) * 1000)
            last = now
    except grpc.RpcError as e:
        if e.code() != grpc.StatusCode.CANCELLED:
            ended = describe(e)
    finally:
        done.set()
        if stream_id:
            grant.untrack(stream_id)
    if STOP.is_set():
        ended = "stopped"
    elapsed = time.perf_counter() - started
    total = sum(per_symbol.values())
    negative = [d for d in delivery if d < 0]
    note = f"{', '.join(f'{s} {n}' for s, n in per_symbol.items()) or 'no ticks'}; ended: {ended}"
    rows = [
        summarize("ticks", "delivery (receive - node_time_ms)", "grpc", delivery, 0, None, note),
        summarize("ticks", "inter-arrival", "grpc", gaps, 0, total / elapsed if elapsed else None),
    ]
    clock = ("same clock assumed: valid only on the node's machine or with NTP on both; "
             "node_time_ms is whole ms, so values within 1 ms are rounding")
    if negative:
        clock += f"\n  {len(negative)} negative delivery value(s), lowest {min(negative):.2f} ms"
        if min(negative) < -1:
            clock += ": the two clocks disagree, so the delivery numbers are not valid"
    return rows, clock


def open_session(channel, grant):
    """(session_id, owned, open row). Reuses a session the node holds for this account;
    otherwise opens one, timed once. Never retried: brokers count failed logins."""
    sessions = rpc.SessionServiceStub(channel)
    listed = sessions.ListSessions(pb.ListSessionsRequest(), metadata=grant.md(), timeout=10)
    for s in listed.sessions:  # a one-account grant lists only this account's sessions
        if s.alive and s.account == LOGIN:
            print(f"Using the node's open session for {LOGIN} ({s.session_id})")
            return s.session_id, False, summarize("open", "CreateSession -> warm", "grpc", [], 0, None,
                                                   "session reused, not measured")
    req = pb.CreateSessionRequest(account=LOGIN, password=PASSWORD, server=SERVER)
    if HOST:
        req.host, req.port = HOST, PORT
    t0 = time.perf_counter_ns()
    try:
        created = sessions.CreateSession(req, metadata=grant.md(), timeout=60)
    except grpc.RpcError as e:
        raise SystemExit(f"CreateSession failed, stopping (not retried): {describe(e)}")
    ms = (time.perf_counter_ns() - t0) / 1e6
    if not created.session_id:
        raise SystemExit(f"CreateSession failed, stopping (not retried): {created.detail}")
    print(f"Opened session for {LOGIN} (warm={created.warm})")
    return created.session_id, True, summarize("open", "CreateSession -> warm", "grpc", [ms], 0, None,
                                                f"warm={created.warm}")


class NotDemo(Exception):
    pass


class Mine:
    """What this run opened: `opened` = not closed yet, `every` = all of it, `unconfirmed` =
    the positions listed before an order whose reply was lost (None = no such order)."""

    def __init__(self):
        self.opened, self.every, self.unconfirmed = [], [], None

    def add(self, ticket):
        self.opened.append(ticket)
        self.every.append(ticket)
        self.unconfirmed = None


def trade_rows(channel, grant, session_id, mine):
    """BENCH_TRADES rounds of: Demo check, OpenMarket, Demo check, ClosePosition, until done,
    an error or Ctrl-C. What is still open on the way out is left in `mine` for the caller."""
    ref = pb.SessionRef(session_id=session_id)
    accounts = rpc.AccountServiceStub(channel)
    trades = rpc.TradeServiceStub(channel)
    opens, closes, open_codes, close_codes = [], [], [], []
    errors = {"open": 0, "close": 0}  # failed or refused calls
    stopped, phase = "", "open"
    try:
        require_demo(accounts, grant, ref)
        print("  account_type 'Demo' (checked again before every open and close)")
        for i in range(TRADES):
            if STOP.is_set():
                stopped = "stopped after Ctrl-C"
                break
            require_demo(accounts, grant, ref)
            mine.unconfirmed = position_tickets(accounts, grant, ref)
            t0 = time.perf_counter_ns()
            try:
                o = trades.OpenMarket(pb.OpenMarketRequest(session_id=session_id, symbol=SYMBOL, buy=True,
                                                           volume=VOLUME, comment="tickerall benchmark"),
                                      metadata=grant.md(), timeout=30)
            except grpc.RpcError as e:  # the order may still have filled: the cleanup looks for it
                errors["open"] += 1
                stopped = f"OpenMarket {describe(e)}"
                break
            open_ms = (time.perf_counter_ns() - t0) / 1e6
            open_codes.append(opt(o, "retcode"))
            if not (o.ok and o.accepted):
                mine.unconfirmed = None  # refused: nothing was opened
                errors["open"] += 1
                stopped = f"OpenMarket refused: retcode={opt(o, 'retcode')} {o.detail!r}"
                break
            if not o.HasField("position_ticket"):
                stopped = "OpenMarket accepted without a ticket"
                break  # the cleanup looks the position up
            ticket = o.position_ticket
            mine.add(ticket)
            opens.append(open_ms)

            require_demo(accounts, grant, ref)
            phase = "close"
            t0 = time.perf_counter_ns()
            c = trades.ClosePosition(pb.ClosePositionRequest(session_id=session_id, ticket=ticket),
                                     metadata=grant.md(), timeout=30)
            close_ms = (time.perf_counter_ns() - t0) / 1e6
            close_codes.append(opt(c, "retcode"))
            print(f"  trade {i + 1}: ticket {ticket} open {open_ms:.2f} ms (retcode {opt(o, 'retcode')}), "
                  f"close {close_ms:.2f} ms (retcode {opt(c, 'retcode')})", flush=True)
            if not (c.ok and c.accepted):
                errors["close"] += 1
                stopped = f"ClosePosition refused: {c.detail!r}"
                break
            phase = "open"
            mine.opened.remove(ticket)
            closes.append(close_ms)
            STOP.wait(1)  # one round per second at most
    except (NotDemo, grpc.RpcError) as e:
        if isinstance(e, grpc.RpcError) and phase == "close":
            errors["close"] += 1
        stopped = describe(e)
    if stopped:
        print(f"  {stopped}")
    tally = lambda codes: "retcodes: " + (", ".join(f"{k} x{codes.count(k)}" for k in sorted(set(codes), key=str)) or "-")
    return [summarize("trade", "OpenMarket", "grpc", opens, errors["open"], None, tally(open_codes)),
            summarize("trade", "ClosePosition", "grpc", closes, errors["close"], None, tally(close_codes))]


def require_demo(accounts, grant, ref):
    account_type = accounts.GetAccount(ref, metadata=grant.md(), timeout=10).account_type
    if account_type != "Demo":
        raise NotDemo(f"refusing to trade: the broker reports this account as {account_type!r}, not 'Demo'")


def position_tickets(accounts, grant, ref):
    return {p.ticket for p in accounts.ListPositions(ref, metadata=grant.md(), timeout=10).positions}


def find_opened(accounts, grant, ref, before):
    """The position an order with a lost reply opened: new since `before`, same symbol, side and
    volume, no SL/TP (the benchmark sets none); the newest if several. None after 5 s means it
    was not filled. Another app opening the same position in those seconds could be mistaken
    for it."""
    for _ in range(10):
        new = [p for p in accounts.ListPositions(ref, metadata=grant.md(), timeout=10).positions
               if p.ticket not in before and p.symbol == SYMBOL and p.side == "Buy"
               and abs(p.volume - VOLUME) < 1e-9 and p.sl == 0 and p.tp == 0]
        if new:
            return max(new, key=lambda p: (p.open_time_ms, p.ticket)).ticket
        time.sleep(0.5)
    return None


def close_mine(channel, grant, session_id, mine):
    """On exit: find the position of an order whose reply was lost, then close what this run
    opened, checking Demo before each close."""
    ref = pb.SessionRef(session_id=session_id)
    accounts = rpc.AccountServiceStub(channel)
    trades = rpc.TradeServiceStub(channel)
    try:
        if mine.unconfirmed is not None:
            found = find_opened(accounts, grant, ref, mine.unconfirmed)
            print(f"  cleanup: unconfirmed order: {f'found {found}' if found else 'no new position, nothing was filled'}")
            if found:
                mine.add(found)
            mine.unconfirmed = None
        for ticket in list(mine.opened):
            require_demo(accounts, grant, ref)
            c = trades.ClosePosition(pb.ClosePositionRequest(session_id=session_id, ticket=ticket),
                                     metadata=grant.md(), timeout=30)
            print(f"  cleanup: ClosePosition {ticket}: accepted={c.accepted} retcode={opt(c, 'retcode')}")
            if c.ok and c.accepted:
                mine.opened.remove(ticket)
    except (NotDemo, grpc.RpcError) as e:
        print(f"  cleanup: could not close {mine.opened}: {describe(e)}", file=sys.stderr)


def still_listed(channel, grant, session_id, tickets):
    """Which of these tickets the node still lists after up to 10 s, and the account's count."""
    ref = pb.SessionRef(session_id=session_id)
    accounts = rpc.AccountServiceStub(channel)
    for _ in range(20):
        listed = position_tickets(accounts, grant, ref)
        if not tickets & listed:
            break
        time.sleep(0.5)
    return tickets & listed, len(listed)


# ---- main ------------------------------------------------------------------------------------

def main():
    unknown = [b for b in BENCH if b not in MEASUREMENTS]
    if unknown:
        sys.exit(f"BENCH: unknown {unknown}; choose from {', '.join(MEASUREMENTS)}")
    if "trade" in BENCH and TRADES <= 0:
        print("trade: skipped (set BENCH_TRADES=1..20 to run it; demo accounts only)")

    channel = open_channel()
    renew_channel = open_channel(own_connection=True)
    grant = Grant(renew_channel)
    web = Http(grant)
    try:
        h = rpc.HealthServiceStub(channel).Check(pb.HealthCheckRequest(), timeout=5)
    except grpc.RpcError as e:
        sys.exit(f"Health: {describe(e)} (is the node running at {NODE}?)")
    arch = platform.machine().lower()
    environment = {
        "client": f"python {platform.python_version()}, grpcio {grpc.__version__}",
        "os": {"win32": "windows"}.get(sys.platform, sys.platform), "arch": {"x86_64": "amd64", "aarch64": "arm64"}.get(arch, arch), "cpus": os.cpu_count(),
        "node_version": h.node_version, "node_features": list(h.features),
        "grpc_addr": NODE, "grpc_tls": bool(NODE_CA), "http_url": NODE_URL, "http_tls": web.tls,
        "concurrency": CONCURRENCY, "iterations": ITERATIONS, "warmup": WARMUP, "rate": plain(RATE),
        "candle_iterations": CANDLE_ITERATIONS, "seconds": plain(SECONDS), "symbols": SYMBOLS,
        "server": SERVER, "bench": BENCH,
    }
    print(f"Node {h.node_version} at {NODE} (gRPC, {'TLS' if NODE_CA else 'plaintext'}) and {NODE_URL} "
          f"(HTTP); {ITERATIONS} calls after {WARMUP} warm-up, concurrency {CONCURRENCY}, "
          f"{'at most ' + format(RATE, 'g') + '/s' if RATE > 0 else 'no rate cap'}")

    rows, extra, session_id, owned, mine = [], {}, None, False, Mine()
    try:
        if "baseline" in BENCH or "unary" in BENCH:
            rows += baseline_rows(channel, web)
        if not STOP.is_set() and (any(b in BENCH for b in ("unary", "ticks", "open")) or TRADING):
            session_id, owned, open_row = open_session(channel, grant)
            if owned or "open" in BENCH:
                rows.append(open_row)
                print_table("open (one CreateSession, timed once; never retried)", [open_row])
        if "baseline" in BENCH and "unary" not in BENCH:
            print_table("baseline", [r for r in rows if r["measurement"] == "baseline"])
        if "unary" in BENCH and not STOP.is_set():
            u = unary_rows(channel, web, grant, session_id, owned)
            rows += u
            skipped = any(r["note"].startswith("skipped") for r in u)
            title = "unary" if skipped else (f"unary (GetCandles: {CANDLE_ITERATIONS} calls of {CANDLE_TIMEFRAME} x "
                                             f"{CANDLE_HOURS} h, at most {CANDLE_RATE:g}/s)")
            print_table(title, [r for r in rows if r["measurement"] == "baseline"] + u)
        if "ticks" in BENCH and not STOP.is_set():
            print(f"\nStreaming {', '.join(SYMBOLS)} for {SECONDS:g} s ...", flush=True)
            t, clock = tick_rows(channel, grant, session_id)
            rows += t
            extra["ticks_clock"] = clock
            print_table("ticks (StreamTicks)", t)
            print(clock)
        if TRADING and not STOP.is_set():
            print(f"\nTrading {TRADES} x {VOLUME} {SYMBOL} (demo only) ...", flush=True)
            t = trade_rows(channel, grant, session_id, mine)
            rows += t
            print_table("trade (round trip to the broker)", t)
    except grpc.RpcError as e:
        print(f"gRPC error: {describe(e)}")
    finally:
        # Cleanup runs to the end: a second Ctrl-C (or SIGTERM) does not cut it short.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if session_id and (mine.every or mine.unconfirmed is not None):
            close_mine(channel, grant, session_id, mine)
            try:
                left, listed = still_listed(channel, grant, session_id, set(mine.every))
                print(f"positions opened by this run: {len(mine.every)}, still listed: {len(left)} "
                      f"(the account lists {listed} open position(s))")
            except grpc.RpcError as e:
                print(f"ListPositions: {describe(e)}; opened by this run: {mine.every}, not closed: {mine.opened}")
        if session_id and owned and not KEEP_SESSION:
            try:
                rpc.SessionServiceStub(channel).CloseSession(pb.SessionRef(session_id=session_id),
                                                             metadata=grant.md(), timeout=10)
                print(f"Closed session {session_id}")
            except grpc.RpcError as e:
                print(f"CloseSession {session_id}: {describe(e)}")
        elif session_id and owned:
            print(f"Left session {session_id} open (BENCH_KEEP_SESSION=1)")
        if OUT and rows:
            try:
                write_out(OUT, environment, rows, extra)
            except OSError as e:
                print(f"BENCH_OUT: {e}")
        grant.stop()
        web.close()
        channel.close()
        renew_channel.close()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    main()
