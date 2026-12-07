"""Sample app for the compose template: talks to the node at node:8081 on the compose network.

Waits for the node, opens a session, prints the account, then streams ticks with the grant
renewed in place until the container stops (docker compose stop sends SIGTERM).
"""

import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request

import grpc

from tickerall.node.v1 import node_pb2 as pb
from tickerall.node.v1 import node_pb2_grpc as rpc


def stop(msg):
    """Exit 0: with restart on-failure, Docker does not start the app again. Used for a
    refused login and missing settings, which a restart would only repeat."""
    print(msg, file=sys.stderr)
    sys.exit(0)


def env(name, default=None):
    value = os.environ.get(name, "")
    if value:
        return value
    if default is None:
        stop(f"{name} is required (set it in .env)")
    return default


API_URL = env("TICKERALL_API_URL", "https://api.tickerall.com").rstrip("/")
API_KEY = env("TICKERALL_API_KEY")
NODE = env("NODE_GRPC_ADDR", "node:8081")
LOGIN = int(env("MT5_LOGIN"))
PASSWORD = env("MT5_PASSWORD")
SERVER = env("MT5_SERVER")
SYMBOL = env("SYMBOL", "EURUSD")
GRANT_TTL = int(env("GRANT_TTL_SECONDS", "300"))


def opt(msg, field):
    """An optional proto field, or None when the node has not received it (0 is a real 0)."""
    return getattr(msg, field) if msg.HasField(field) else None


def request_grant():
    body = json.dumps({"accountRefs": [f"{SERVER.lower()}/{LOGIN}"], "ttlSeconds": GRANT_TTL}).encode()
    req = urllib.request.Request(f"{API_URL}/v1/node/grant", data=body, method="POST",
                                 headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)["token"]


class Grant:
    def __init__(self):
        self._lock = threading.Lock()
        self._token = request_grant()
        self.stream_id = None

    def metadata(self):
        with self._lock:
            return (("authorization", f"Bearer {self._token}"),)

    def keep_renewing(self, renew_channel, done):
        """Every half grant lifetime: a fresh grant, handed to the open stream. After a
        failure, retry every 5 s (up to 6 times) before waiting for the next round."""
        sessions = rpc.SessionServiceStub(renew_channel)
        delay, failures = max(1, GRANT_TTL / 2), 0
        while not done.wait(delay):
            try:
                token = request_grant()
                with self._lock:
                    self._token = token
                if self.stream_id:
                    r = sessions.RenewStreamGrant(pb.RenewStreamGrantRequest(stream_id=self.stream_id),
                                                  metadata=self.metadata(), timeout=10)
                    print(f"renewed stream, valid until {r.valid_until_unix}")
                delay, failures = max(1, GRANT_TTL / 2), 0
            except Exception as e:  # keep the old grant and try again soon
                failures += 1
                delay = 5 if failures < 6 else max(1, GRANT_TTL / 2)
                print(f"renew failed: {e}")


def main():
    # Plaintext: the node is only reachable on this compose project's network.
    channel = grpc.insecure_channel(NODE)
    renew_channel = grpc.insecure_channel(NODE, options=[("grpc.use_local_subchannel_pool", 1)])

    health = rpc.HealthServiceStub(channel)
    for _ in range(30):  # compose already waits for "healthy"; this covers a slow start
        try:
            h = health.Check(pb.HealthCheckRequest(), timeout=5)
            print(f"node {NODE}: status={h.status} version={h.node_version}")
            break
        except grpc.RpcError:
            time.sleep(2)

    try:
        grant = Grant()
    except urllib.error.HTTPError as e:
        if 400 <= e.code < 500:  # wrong API key or no licence: a restart would not help
            stop(f"node grant refused: HTTP {e.code} {e.read().decode()[:200]}")
        raise
    sessions = rpc.SessionServiceStub(channel)
    # Never retry CreateSession: brokers count repeated failed logins. A refused login stops
    # the app (exit 0, no restart) until the settings are fixed.
    try:
        created = sessions.CreateSession(pb.CreateSessionRequest(account=LOGIN, password=PASSWORD, server=SERVER),
                                         metadata=grant.metadata(), timeout=60)
    except grpc.RpcError as e:
        stop(f"login failed, not retrying: {e.code().name} {e.details()}")
    ref = pb.SessionRef(session_id=created.session_id)
    print(f"session open (warm={created.warm})")

    done = threading.Event()
    threading.Thread(target=grant.keep_renewing, args=(renew_channel, done), daemon=True).start()
    stream = None
    try:
        a = rpc.AccountServiceStub(channel).GetAccount(ref, metadata=grant.metadata(), timeout=10)
        print(f"account: type={a.account_type} balance={opt(a, 'balance')}")
        stream = rpc.QuoteServiceStub(channel).StreamTicks(
            pb.StreamTicksRequest(session_id=created.session_id, symbols=[SYMBOL]), metadata=grant.metadata())
        grant.stream_id = dict(stream.initial_metadata()).get("x-tickerall-stream-id")
        for tick in stream:
            print(f"tick #{tick.seq} {tick.symbol} bid={opt(tick, 'bid')} ask={opt(tick, 'ask')}")
    except KeyboardInterrupt:
        print("stopping")
    except grpc.RpcError as e:
        if e.code() in (grpc.StatusCode.NOT_FOUND, grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.INVALID_ARGUMENT):
            # Unknown symbol, or the grant does not cover it: a restart would log in again for nothing.
            stop(f"stream refused, not restarting: {e.code().name} {e.details()}")
        if e.code() != grpc.StatusCode.CANCELLED:
            # The session ended or the node went away: exit 1, Docker restarts the app.
            sys.exit(f"stream ended: {e.code().name} {e.details()}")
    finally:
        # A second SIGTERM (or Ctrl-C) must not cut the cleanup short.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if stream is not None:
            stream.cancel()
        done.set()
        try:
            sessions.CloseSession(ref, metadata=grant.metadata(), timeout=10)
            print("session closed")
        except grpc.RpcError as e:  # e.g. the session already ended with the node
            print(f"CloseSession: {e.code().name}")


def on_sigterm(signum, frame):
    raise KeyboardInterrupt  # docker stop: close the session cleanly


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, on_sigterm)
    main()
