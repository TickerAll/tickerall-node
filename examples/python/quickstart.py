"""TickerAll Node quickstart (Python, gRPC).

Connects to a running TickerAll Node, opens a session for one MT5 account, reads the
account and its positions, streams ticks while renewing the node grant in place, and
(only with DEMO_TRADE=1, on a demo account) opens and closes a 0.01-lot position.

See README.md in this folder for setup.
"""

import json
import os
import sys
import threading
import time
import urllib.request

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
# Optional: pin one trade server. Without MT5_HOST the node resolves MT5_SERVER itself.
HOST = os.environ.get("MT5_HOST", "")
PORT = int(env("MT5_PORT", "443"))
SYMBOL = env("SYMBOL", "EURUSD")
STREAM_SECONDS = float(env("STREAM_SECONDS", "30"))
# How many ticks to print: a number (default 3) or "all".
PRINT_TICKS = env("PRINT_TICKS", "3")
PRINT_LIMIT = None if PRINT_TICKS.lower() == "all" else int(PRINT_TICKS)
GRANT_TTL = int(env("GRANT_TTL_SECONDS", "300"))
ACCOUNT_REF = f"{SERVER.lower()}/{LOGIN}"


# ---- node grants ---------------------------------------------------------------------

def request_grant():
    """Ask the TickerAll API for a node grant scoped to this one account."""
    body = json.dumps({"accountRefs": [ACCOUNT_REF], "ttlSeconds": GRANT_TTL}).encode()
    req = urllib.request.Request(
        f"{API_URL}/v1/node/grant",
        data=body,
        method="POST",
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.load(resp)
    return data["token"], data["exp"]


class Grant:
    """The current grant; a background thread replaces it at half its lifetime."""

    def __init__(self):
        self._lock = threading.Lock()
        self._token, self.exp = request_grant()

    def metadata(self):
        with self._lock:
            return (("authorization", f"Bearer {self._token}"),)

    def refresh(self):
        token, exp = request_grant()
        with self._lock:
            self._token, self.exp = token, exp


def keep_renewing(grant, renew_channel, stream_ids, stop):
    """Every half grant lifetime: get a fresh grant and hand it to every open stream.
    After a failure, retry every 5 s (up to 6 times) before waiting for the next round."""
    sessions = rpc.SessionServiceStub(renew_channel)
    delay, failures = max(1, GRANT_TTL / 2), 0
    while not stop.wait(delay):
        ok = True
        try:
            grant.refresh()
        except Exception as e:  # keep the old grant and try again soon
            print(f"  renew: could not get a grant: {e}")
            ok = False
        for stream_id in list(stream_ids) if ok else []:
            try:
                r = sessions.RenewStreamGrant(
                    pb.RenewStreamGrantRequest(stream_id=stream_id),
                    metadata=grant.metadata(),
                    timeout=10,
                )
                print(f"  renewed stream {stream_id[:8]}..., valid until {r.valid_until_unix}")
            except grpc.RpcError as e:
                print(f"  renew stream {stream_id[:8]}... failed: {e.code().name} {e.details()}")
                ok = False
        failures = 0 if ok else failures + 1
        delay = 5 if 0 < failures < 6 else max(1, GRANT_TTL / 2)


# ---- connection ----------------------------------------------------------------------

def open_channel(own_connection=False):
    # Channels to the same address share one connection unless asked not to; renewals get a
    # connection of their own (one whose stream slots are all taken cannot carry the renewal).
    options = [("grpc.use_local_subchannel_pool", 1)] if own_connection else []
    ca = os.environ.get("NODE_GRPC_CA")
    if ca:  # the node serves TLS (it is reachable beyond localhost)
        with open(ca, "rb") as f:
            creds = grpc.ssl_channel_credentials(root_certificates=f.read())
        return grpc.secure_channel(NODE, creds, options=options)
    return grpc.insecure_channel(NODE, options=options)  # loopback only


def main():
    channel = open_channel()
    renew_channel = open_channel(own_connection=True)
    grant = Grant()

    health = rpc.HealthServiceStub(channel).Check(pb.HealthCheckRequest(), timeout=5)
    print(f"Health: status={health.status} version={health.node_version}")

    sessions = rpc.SessionServiceStub(channel)
    accounts = rpc.AccountServiceStub(channel)
    quotes = rpc.QuoteServiceStub(channel)
    trades = rpc.TradeServiceStub(channel)

    # CreateSession connects the broker account. Never retry it automatically: a failure is
    # often a wrong password, and brokers count repeated failed logins.
    t0 = time.monotonic()
    created = sessions.CreateSession(
        pb.CreateSessionRequest(
            account=LOGIN, password=PASSWORD, server=SERVER,
            **({"host": HOST, "port": PORT} if HOST else {}),
        ),
        metadata=grant.metadata(),
        timeout=60,
    )
    session = pb.SessionRef(session_id=created.session_id)
    print(f"CreateSession: warm={created.warm} in {time.monotonic() - t0:.1f}s")

    stop = threading.Event()
    stream_ids = []
    threading.Thread(target=keep_renewing, args=(grant, renew_channel, stream_ids, stop), daemon=True).start()

    try:
        account = accounts.GetAccount(session, metadata=grant.metadata(), timeout=10)
        print(
            f"GetAccount: type={account.account_type} balance={account.balance} "
            f"equity={account.equity} leverage={account.leverage}"
        )
        positions = accounts.ListPositions(session, metadata=grant.metadata(), timeout=10).positions
        print(f"ListPositions: {len(positions)} open")
        for p in positions[:5]:
            print(f"  {p.ticket} {p.symbol} {p.side} {p.volume} @ {p.open_price}")

        # Stream ticks. The stream id arrives in the initial metadata; the renewal thread
        # hands each fresh grant to it, so the stream outlives the grant it was opened with.
        stream = quotes.StreamTicks(
            pb.StreamTicksRequest(session_id=created.session_id, symbols=[SYMBOL]),
            metadata=grant.metadata(),
        )
        stream_id = dict(stream.initial_metadata()).get("x-tickerall-stream-id")
        if stream_id:
            stream_ids.append(stream_id)
        timer = threading.Timer(STREAM_SECONDS, stream.cancel)
        timer.start()
        count = 0
        try:
            for tick in stream:
                count += 1
                if PRINT_LIMIT is None or count <= PRINT_LIMIT:
                    print(f"  tick #{tick.seq} {tick.symbol} bid={tick.bid} ask={tick.ask}")
        except grpc.RpcError as e:
            if e.code() != grpc.StatusCode.CANCELLED:
                print(f"  tick stream ended: {e.code().name} {e.details()}")
        timer.cancel()
        stream_ids.clear()
        print(f"StreamTicks {SYMBOL}: {count} ticks in {STREAM_SECONDS:.0f}s")

        if os.environ.get("DEMO_TRADE") == "1":
            demo_trade(accounts, trades, session, grant)
    finally:
        stop.set()
        closed = sessions.CloseSession(session, metadata=grant.metadata(), timeout=10)
        print(f"CloseSession: closed={closed.closed}")


def demo_trade(accounts, trades, session, grant):
    """DEMO ACCOUNTS ONLY: open 0.01 lot and close it again."""
    account = accounts.GetAccount(session, metadata=grant.metadata(), timeout=10)
    if account.account_type != "Demo":
        print(f"Demo trade skipped: the broker reports this account as {account.account_type!r}, not 'Demo'")
        return
    opened = trades.OpenMarket(
        pb.OpenMarketRequest(session_id=session.session_id, symbol=SYMBOL, buy=True, volume=0.01),
        metadata=grant.metadata(),
        timeout=30,
    )
    print(
        f"OpenMarket: ok={opened.ok} accepted={opened.accepted} ticket={opened.position_ticket} "
        f"retcode={opened.retcode} detail={opened.detail!r}"
    )
    if not (opened.accepted and opened.HasField("position_ticket")):
        return
    closed = trades.ClosePosition(
        pb.ClosePositionRequest(session_id=session.session_id, ticket=opened.position_ticket),
        metadata=grant.metadata(),
        timeout=30,
    )
    print(f"ClosePosition: ok={closed.ok} accepted={closed.accepted} detail={closed.detail!r}")


if __name__ == "__main__":
    try:
        main()
    except grpc.RpcError as e:
        sys.exit(f"gRPC error: {e.code().name} {e.details()}")
