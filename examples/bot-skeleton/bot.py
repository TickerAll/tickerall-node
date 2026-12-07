"""Trading bot skeleton (Python, gRPC): ticks -> signal -> risk caps -> order.

Read-only by default: it logs what it WOULD do. It places orders only with DEMO_TRADE=1,
and only while the broker reports the account as "Demo" (checked before every order).
The signal is a placeholder moving-average cross: replace it with your own.

See README.md in this folder for setup.
"""

import json
import os
import signal
import sys
import threading
import time
import urllib.request
from collections import deque
from datetime import datetime, timezone

import grpc

from tickerall.node.v1 import node_pb2 as pb
from tickerall.node.v1 import node_pb2_grpc as rpc


def env(name, default=None):
    value = os.environ.get(name, "")
    if value:
        return value
    if default is None:
        sys.exit(f"{name} is required")
    return default


API_URL = env("TICKERALL_API_URL", "https://api.tickerall.com").rstrip("/")
API_KEY = env("TICKERALL_API_KEY")
NODE = env("NODE_GRPC_ADDR", "127.0.0.1:8081")
LOGIN = int(env("MT5_LOGIN"))
PASSWORD = env("MT5_PASSWORD")
SERVER = env("MT5_SERVER")
HOST = os.environ.get("MT5_HOST", "")  # optional: pin one trade server
PORT = int(env("MT5_PORT", "443"))
SYMBOL = env("SYMBOL", "EURUSD")
GRANT_TTL = int(env("GRANT_TTL_SECONDS", "300"))
ACCOUNT_REF = f"{SERVER.lower()}/{LOGIN}"

# Risk caps.
LOTS = float(env("LOTS", "0.01"))                       # volume of each order
MAX_LOTS = float(env("MAX_LOTS", "0.01"))               # largest order allowed (the grant enforces it too)
MAX_OPEN_POSITIONS = int(env("MAX_OPEN_POSITIONS", "1"))  # on the whole account
COOLDOWN_SECONDS = float(env("COOLDOWN_SECONDS", "300"))  # per symbol, between orders
LIVE = os.environ.get("DEMO_TRADE") == "1"

# Set by Ctrl-C or SIGTERM. The call in flight finishes (so an order's ticket is recorded), no
# new order goes out, then the bot closes what it opened and exits.
STOP = threading.Event()


def opt(msg, field):
    """An optional proto field, or None when the node has not received it (0 is a real 0)."""
    return getattr(msg, field) if msg.HasField(field) else None


def log(msg):
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {msg}", flush=True)


def on_signal(signum, frame):
    # Only set the flag (and write with os.write: a print() here could interrupt one in progress).
    first = not STOP.is_set()
    STOP.set()
    if first:
        try:
            os.write(sys.stdout.fileno(), f"{datetime.now(timezone.utc):%H:%M:%S} stopping\n".encode())
        except OSError:
            pass


# ---- signal: REPLACE THIS ----------------------------------------------------------------

class Signal:
    """Placeholder: a fast/slow moving average of the mid price, crossing.

    on_tick returns "buy" when the fast average crosses above the slow one, "sell" when it
    crosses below, else None. It is here to show the plumbing, not to make money.
    """

    def __init__(self, fast=int(env("FAST_TICKS", "20")), slow=int(env("SLOW_TICKS", "100"))):
        self.fast, self.slow = deque(maxlen=fast), deque(maxlen=slow)
        self.above = None

    def on_tick(self, bid, ask):
        mid = (bid + ask) / 2
        self.fast.append(mid)
        self.slow.append(mid)
        if len(self.slow) < self.slow.maxlen:
            return None
        above = sum(self.fast) / len(self.fast) > sum(self.slow) / len(self.slow)
        crossed = self.above is not None and above != self.above
        self.above = above
        return ("buy" if above else "sell") if crossed else None


# ---- risk caps ---------------------------------------------------------------------------

class Risk:
    def __init__(self):
        self.last_order = {}  # symbol -> time of the last order

    def refuse(self, symbol, open_positions):
        """Why an order may not go out now, or None."""
        if LOTS > MAX_LOTS:
            return f"LOTS {LOTS} is above MAX_LOTS {MAX_LOTS}"
        if open_positions >= MAX_OPEN_POSITIONS:
            return f"{open_positions} open, MAX_OPEN_POSITIONS is {MAX_OPEN_POSITIONS}"
        wait = self.last_order.get(symbol, -COOLDOWN_SECONDS) + COOLDOWN_SECONDS - time.monotonic()
        if wait > 0:
            return f"cooldown, {wait:.0f}s left"
        return None

    def record(self, symbol):
        self.last_order[symbol] = time.monotonic()


# ---- node grants and connection ------------------------------------------------------------

def request_grant():
    """A grant for this one account: read-only unless DEMO_TRADE=1, capped at MAX_LOTS."""
    body = {"accountRefs": [ACCOUNT_REF], "ttlSeconds": GRANT_TTL}
    body.update({"maxLots": MAX_LOTS} if LIVE else {"readOnly": True})
    req = urllib.request.Request(
        f"{API_URL}/v1/node/grant", data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)["token"]


class Grant:
    """The current grant; replaced at half its lifetime and handed to the open stream."""

    def __init__(self):
        self._lock = threading.Lock()
        self._token = request_grant()
        self.stream_id = None

    def metadata(self):
        with self._lock:
            return (("authorization", f"Bearer {self._token}"),)

    def keep_renewing(self, renew_channel, done):
        """After a failure, retry every 5 s (up to 6 times) before waiting for the next round."""
        sessions = rpc.SessionServiceStub(renew_channel)
        delay, failures = max(1, GRANT_TTL / 2), 0
        while not done.wait(delay):
            try:
                token = request_grant()
                with self._lock:
                    self._token = token
                if self.stream_id:
                    sessions.RenewStreamGrant(pb.RenewStreamGrantRequest(stream_id=self.stream_id),
                                              metadata=self.metadata(), timeout=10)
                delay, failures = max(1, GRANT_TTL / 2), 0
            except Exception as e:  # keep the old grant and try again soon
                failures += 1
                delay = 5 if failures < 6 else max(1, GRANT_TTL / 2)
                log(f"renew failed: {e}")


def open_channel(own_connection=False):
    # Renewals get a connection of their own (see docs/api.md, streams and grant renewal).
    options = [("grpc.use_local_subchannel_pool", 1)] if own_connection else []
    ca = os.environ.get("NODE_GRPC_CA")
    if ca:  # the node serves TLS
        with open(ca, "rb") as f:
            return grpc.secure_channel(NODE, grpc.ssl_channel_credentials(f.read()), options=options)
    return grpc.insecure_channel(NODE, options=options)  # loopback only


# ---- the bot -------------------------------------------------------------------------------

class Bot:
    def __init__(self, channel, grant, session_id):
        self.accounts = rpc.AccountServiceStub(channel)
        self.trades = rpc.TradeServiceStub(channel)
        self.grant, self.session_id = grant, session_id
        self.ref = pb.SessionRef(session_id=session_id)
        self.signal, self.risk = Signal(), Risk()
        self.mine = {}  # ticket -> side ("Buy"/"Sell") of positions this bot opened and has not closed
        self.unconfirmed = None  # (positions listed before, side) of an order sent without a ticket back

    def is_demo(self):
        account_type = self.accounts.GetAccount(self.ref, metadata=self.grant.metadata(), timeout=10).account_type
        if account_type != "Demo":
            log(f"REFUSED: the broker reports this account as {account_type!r}, not 'Demo'")
        return account_type == "Demo"

    def on_tick(self, tick):
        if STOP.is_set() or not (tick.HasField("bid") and tick.HasField("ask")):
            return
        side = self.signal.on_tick(tick.bid, tick.ask)
        if side:
            self.act(side, tick)

    def act(self, side, tick):
        log(f"signal: {side} {SYMBOL} (bid={tick.bid} ask={tick.ask})")
        # Close this bot's positions on the other side first (never positions it did not open).
        other = "Sell" if side == "buy" else "Buy"
        for ticket, held in list(self.mine.items()):
            if held == other:
                self.close(ticket, f"{other} {LOTS}")

        # Open positions on the account, plus this bot's own (a refused close still counts).
        listed = self.accounts.ListPositions(self.ref, metadata=self.grant.metadata(), timeout=10).positions
        open_now = {p.ticket for p in listed} | set(self.mine)
        reason = self.risk.refuse(SYMBOL, len(open_now))
        if reason:
            log(f"  skip {side}: {reason}")
            return
        self.risk.record(SYMBOL)
        if not LIVE:
            log(f"  WOULD open {side} {LOTS} {SYMBOL} (read-only; DEMO_TRADE=1 to act on a demo account)")
            return
        # If the reply never comes (timeout) or carries no ticket, this snapshot finds the position.
        before = self.position_tickets()
        if not self.is_demo() or STOP.is_set():  # the last check: the order goes out right after
            return
        held = "Buy" if side == "buy" else "Sell"
        self.unconfirmed = (before, held)
        r = self.trades.OpenMarket(
            pb.OpenMarketRequest(session_id=self.session_id, symbol=SYMBOL, buy=side == "buy", volume=LOTS),
            metadata=self.grant.metadata(), timeout=30)  # an error leaves it unconfirmed for the cleanup
        log(f"  OpenMarket {side} {LOTS}: accepted={r.accepted} ticket={opt(r, 'position_ticket')} "
            f"retcode={opt(r, 'retcode')} detail={r.detail!r}")
        if r.accepted and r.HasField("position_ticket"):
            self.mine[r.position_ticket] = held
            self.unconfirmed = None
        elif r.accepted:
            self.find_unconfirmed()
        else:
            self.unconfirmed = None  # refused: nothing was opened

    def position_tickets(self):
        return {p.ticket for p in self.accounts.ListPositions(self.ref, metadata=self.grant.metadata(), timeout=10).positions}

    def find_unconfirmed(self):
        """Record and return the position of an order whose reply had no ticket (or None). Only a position that was
        not listed before the order counts, with the same symbol, side and volume and no SL/TP
        (the bot sets none); at most one, the newest. None after 5 s means it was not filled.
        An identical position another app opened in those seconds could be taken for it."""
        before, held = self.unconfirmed
        for _ in range(10):
            new = [p for p in self.accounts.ListPositions(self.ref, metadata=self.grant.metadata(), timeout=10).positions
                   if p.ticket not in before and p.symbol == SYMBOL and p.side == held
                   and abs(p.volume - LOTS) < 1e-9 and p.sl == 0 and p.tp == 0]
            if new:
                ticket = max(new, key=lambda p: (p.open_time_ms, p.ticket)).ticket
                self.mine[ticket] = held
                self.unconfirmed = None
                log(f"  unconfirmed order: found position {ticket}")
                return ticket
            time.sleep(0.5)
        self.unconfirmed = None
        log("  unconfirmed order: no new position, nothing was filled")
        return None

    def close(self, ticket, what):
        if not self.is_demo():
            return
        r = self.trades.ClosePosition(pb.ClosePositionRequest(session_id=self.session_id, ticket=ticket),
                                      metadata=self.grant.metadata(), timeout=30)
        log(f"  ClosePosition {ticket} ({what}): accepted={r.accepted} retcode={opt(r, 'retcode')} detail={r.detail!r}")
        if r.accepted:
            del self.mine[ticket]

    def close_mine(self):
        """On exit: close what this bot opened (demo only). The known positions first, then the
        one of an order whose reply was lost; one failed call does not stop the others."""
        for ticket in list(self.mine):
            self.try_close(ticket, "opened by this bot")
        if self.unconfirmed is not None:
            try:
                ticket = self.find_unconfirmed()
            except grpc.RpcError as e:
                log(f"  could not look for the unconfirmed order: {e.code().name} {e.details()}")
                return
            if ticket is not None:
                self.try_close(ticket, "unconfirmed order")

    def try_close(self, ticket, what):
        try:
            self.close(ticket, what)
        except grpc.RpcError as e:
            log(f"  could not close {ticket}: {e.code().name} {e.details()}")


def main():
    log(f"{'DEMO_TRADE=1: orders on a demo account' if LIVE else 'read-only: logging what it would do'}; "
        f"{SYMBOL} LOTS={LOTS} MAX_LOTS={MAX_LOTS} MAX_OPEN_POSITIONS={MAX_OPEN_POSITIONS} "
        f"COOLDOWN_SECONDS={COOLDOWN_SECONDS:.0f}")
    channel, renew_channel = open_channel(), open_channel(own_connection=True)
    grant = Grant()
    sessions = rpc.SessionServiceStub(channel)
    if STOP.is_set():  # a signal before the session exists: no broker login needed
        return

    # Never retry CreateSession automatically: brokers count repeated failed logins.
    req = pb.CreateSessionRequest(account=LOGIN, password=PASSWORD, server=SERVER)
    if HOST:
        req.host, req.port = HOST, PORT
    session_id = sessions.CreateSession(req, metadata=grant.metadata(), timeout=60).session_id
    bot = Bot(channel, grant, session_id)
    done = threading.Event()
    threading.Thread(target=grant.keep_renewing, args=(renew_channel, done), daemon=True).start()
    stream = None
    try:
        account = bot.accounts.GetAccount(bot.ref, metadata=grant.metadata(), timeout=10)
        log(f"session open: account_type={account.account_type!r} balance={opt(account, 'balance')}")
        if not STOP.is_set():
            stream = rpc.QuoteServiceStub(channel).StreamTicks(
                pb.StreamTicksRequest(session_id=session_id, symbols=[SYMBOL]), metadata=grant.metadata())
            grant.stream_id = dict(stream.initial_metadata()).get("x-tickerall-stream-id")
            # On a signal, end the stream: the loop below then stops after the tick in hand.
            threading.Thread(target=lambda s=stream: STOP.wait() and s.cancel(), daemon=True).start()
            log("watching ticks (Ctrl-C to stop)")
            for tick in stream:
                bot.on_tick(tick)
    except grpc.RpcError as e:
        if not (e.code() == grpc.StatusCode.CANCELLED and STOP.is_set()):
            log(f"stopped: {e.code().name} {e.details()}")
    finally:
        # A second Ctrl-C (or SIGTERM) must not cut the cleanup short.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if stream is not None:
            stream.cancel()
        bot.close_mine()
        if bot.mine or bot.unconfirmed:
            log(f"LEFT OPEN: {sorted(bot.mine)}{' and an unconfirmed order' if bot.unconfirmed else ''}; "
                f"close them in your MT5 app")
        done.set()
        sessions.CloseSession(bot.ref, metadata=grant.metadata(), timeout=10)
        log("session closed")


if __name__ == "__main__":
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)  # docker stop / systemd: same as Ctrl-C
    main()
