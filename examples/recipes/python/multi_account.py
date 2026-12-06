"""Several accounts under one grant: one session each, balance and a tick from each.

Accounts come from a file (ACCOUNTS_FILE, one "login,server,password" per line) or from
ACCOUNTS="login@server,login@server" with each password in MT5_PASSWORD_<login>:

    ACCOUNTS_FILE=accounts.txt SYMBOL=EURUSD python multi_account.py

The tick is for the first symbol whose name starts with SYMBOL, so EURUSD also finds a
broker's EURUSD.pro or EURUSDm.
"""

import os

import grpc

from node_client import Account, Node, env, opt, pb


def load_accounts():
    path = os.environ.get("ACCOUNTS_FILE")
    accounts = []
    if path:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    login, server, password = line.split(",", 2)  # the password may contain commas
                    accounts.append(Account(login.strip(), password, server.strip()))
    else:
        for item in env("ACCOUNTS").split(","):
            login, server = item.strip().split("@", 1)
            accounts.append(Account(login, env(f"MT5_PASSWORD_{login}"), server))
    return accounts


def first_tick(node, session_id, prefix):
    names = node.quotes.ListSymbols(pb.ListSymbolsRequest(session_id=session_id, q=prefix),
                                    metadata=node.md(), timeout=10).symbols
    symbol = next((s for s in names if s.upper().startswith(prefix.upper())), None)
    if symbol is None:
        return f"no symbol starting with {prefix}"
    # The stream sends the current quote first; take that one and stop.
    stream = node.quotes.StreamTicks(pb.StreamTicksRequest(session_id=session_id, symbols=[symbol]),
                                     metadata=node.md(), timeout=15)
    try:
        tick = next(stream)
        return f"{tick.symbol} bid={opt(tick, 'bid')} ask={opt(tick, 'ask')}"
    except grpc.RpcError as e:
        return f"{symbol}: no tick ({e.code().name})"
    finally:
        stream.cancel()


def main():
    accounts = load_accounts()
    prefix = env("SYMBOL", "EURUSD")
    # One grant covers every account in the list.
    node = Node([a.ref for a in accounts], read_only=True)
    try:
        for account in accounts:
            try:
                session_id = node.open_session(account)
            except grpc.RpcError as e:  # skip this account; never retry a failed login
                print(f"{account.ref}: could not connect: {e.code().name} {e.details()}")
                continue
            a = node.accounts.GetAccount(pb.SessionRef(session_id=session_id), metadata=node.md(), timeout=10)
            print(f"{account.ref}: type={a.account_type} balance={opt(a, 'balance')} equity={opt(a, 'equity')}")
            print(f"  {first_tick(node, session_id, prefix)}")
    finally:
        node.close()


if __name__ == "__main__":
    main()
