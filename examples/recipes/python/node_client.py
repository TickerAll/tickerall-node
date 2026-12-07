"""Shared helper for the Python recipes: settings, node grants, channels and sessions.

Each recipe builds a `Node` for the accounts it uses. The Node holds the current grant,
replaces it at half its lifetime, and hands every fresh grant to the open streams through
RenewStreamGrant on a connection of its own.
"""

import json
import os
import signal
import sys
import threading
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
GRANT_TTL = int(env("GRANT_TTL_SECONDS", "300"))


class Account:
    """One broker account: login, password, server name, optional pinned host/port."""

    def __init__(self, login, password, server, host="", port=443):
        self.login, self.password, self.server = int(login), password, server
        self.host, self.port = host, int(port)

    @property
    def ref(self):
        return f"{self.server.lower()}/{self.login}"


def account_from_env():
    """The account in MT5_LOGIN / MT5_PASSWORD / MT5_SERVER (MT5_HOST / MT5_PORT optional)."""
    return Account(
        env("MT5_LOGIN"), env("MT5_PASSWORD"), env("MT5_SERVER"),
        os.environ.get("MT5_HOST", ""), env("MT5_PORT", "443"),
    )


def opt(msg, field):
    """An optional proto field, or None when the node has not received it (0 is a real 0)."""
    return getattr(msg, field) if msg.HasField(field) else None


def request_grant(account_refs, read_only=False, max_lots=None):
    """Ask the TickerAll API for a node grant scoped to these accounts."""
    body = {"accountRefs": account_refs, "ttlSeconds": GRANT_TTL}
    if read_only:
        body["readOnly"] = True
    if max_lots is not None:
        body["maxLots"] = max_lots
    req = urllib.request.Request(
        f"{API_URL}/v1/node/grant",
        data=json.dumps(body).encode(),
        method="POST",
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.load(resp)
    return data["token"]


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


class Node:
    """gRPC stubs, the current grant and the background grant renewal."""

    def __init__(self, account_refs, read_only=False, max_lots=None):
        self._grant_args = (account_refs, read_only, max_lots)
        self._token = request_grant(*self._grant_args)
        self._lock = threading.Lock()
        self._streams = set()
        self._owned = []
        self._stop = threading.Event()

        self.channel = open_channel()
        self.renew_channel = open_channel(own_connection=True)
        self.health = rpc.HealthServiceStub(self.channel)
        self.sessions = rpc.SessionServiceStub(self.channel)
        self.accounts = rpc.AccountServiceStub(self.channel)
        self.quotes = rpc.QuoteServiceStub(self.channel)
        self.history = rpc.HistoryServiceStub(self.channel)
        self.candles = rpc.CandleServiceStub(self.channel)
        self.trades = rpc.TradeServiceStub(self.channel)
        threading.Thread(target=self._keep_renewing, daemon=True).start()

    def md(self):
        """Call metadata carrying the current grant."""
        with self._lock:
            return (("authorization", f"Bearer {self._token}"),)

    def _keep_renewing(self):
        """Every half grant lifetime: get a fresh grant and hand it to every open stream.
        After a failure, retry every 5 s (up to 6 times) before waiting for the next round."""
        renewals = rpc.SessionServiceStub(self.renew_channel)
        delay, failures = max(1, GRANT_TTL / 2), 0
        while not self._stop.wait(delay):
            ok = True
            try:
                token = request_grant(*self._grant_args)
            except Exception as e:  # keep the old grant and try again soon
                print(f"  renew: could not get a grant: {e}", file=sys.stderr)
                token, ok = None, False
            if token:
                with self._lock:
                    self._token = token
                    streams = list(self._streams)
                for stream_id in streams:
                    try:
                        r = renewals.RenewStreamGrant(
                            pb.RenewStreamGrantRequest(stream_id=stream_id), metadata=self.md(), timeout=10
                        )
                        print(f"  renewed stream {stream_id[:8]}..., valid until {r.valid_until_unix}", file=sys.stderr)
                    except grpc.RpcError as e:
                        print(f"  renew stream {stream_id[:8]}... failed: {e.code().name} {e.details()}", file=sys.stderr)
                        ok = False
            failures = 0 if ok else failures + 1
            delay = 5 if 0 < failures < 6 else max(1, GRANT_TTL / 2)

    def track(self, stream):
        """Register a stream for renewal; returns its stream id."""
        stream_id = dict(stream.initial_metadata()).get("x-tickerall-stream-id")
        if stream_id:
            with self._lock:
                self._streams.add(stream_id)
        return stream_id

    def untrack(self, stream_id):
        with self._lock:
            self._streams.discard(stream_id)

    def open_session(self, account):
        """Session id for this account: reuses one the node already holds, else connects it.

        CreateSession is never retried automatically: a failure is often a wrong password,
        and brokers count repeated failed logins.
        """
        if self._grant_args[0] == [account.ref]:
            # A one-account grant lists only that account's sessions (server and login).
            listed = self.sessions.ListSessions(pb.ListSessionsRequest(), metadata=self.md(), timeout=10)
            for s in listed.sessions:
                if s.alive and s.account == account.login:
                    print(f"Using the node's open session for {account.login} ({s.session_id})")
                    return s.session_id
        req = pb.CreateSessionRequest(account=account.login, password=account.password, server=account.server)
        if account.host:
            req.host, req.port = account.host, account.port
        created = self.sessions.CreateSession(req, metadata=self.md(), timeout=60)
        if not created.session_id:
            raise RuntimeError(f"CreateSession {account.login}: {created.detail}")
        print(f"Opened session for {account.login} (warm={created.warm})")
        self._owned.append(created.session_id)
        return created.session_id

    def close(self):
        """Close the sessions this process opened (not reused ones) and the channels."""
        ignore_signals()
        self._stop.set()
        for session_id in self._owned:
            try:
                self.sessions.CloseSession(pb.SessionRef(session_id=session_id), metadata=self.md(), timeout=10)
                print(f"Closed session {session_id}")
            except grpc.RpcError as e:
                print(f"CloseSession {session_id}: {e.code().name} {e.details()}")
        self.channel.close()
        self.renew_channel.close()


def ignore_signals():
    """From here on, Ctrl-C and SIGTERM no longer interrupt: cleanup runs to the end."""
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)


def error_code(e):
    """The API error code of a failed call (x-tickerall-error-code), or ''."""
    for key, value in e.trailing_metadata() or ():
        if key == "x-tickerall-error-code":
            return value
    return ""
