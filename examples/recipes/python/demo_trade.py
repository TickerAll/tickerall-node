"""DEMO ACCOUNTS ONLY: market order with SL/TP, move the SL/TP, close.

    SYMBOL=EURUSD python demo_trade.py

Buys the smallest volume (0.01 lot) with a stop loss and take profit 1% away, moves them to
0.5% and 2%, then closes the position. Before every trade it asks the node for the account
type and refuses unless the broker reports "Demo". On Ctrl-C, SIGTERM or a lost reply it
still closes what it opened.
"""

import signal
import sys
import time

import grpc

from node_client import Node, account_from_env, env, ignore_signals, opt, pb

VOLUME = 0.01  # the smallest volume; most brokers' minimum


class NotDemo(Exception):
    pass


def require_demo(node, ref):
    account_type = node.accounts.GetAccount(ref, metadata=node.md(), timeout=10).account_type
    print(f"  account_type={account_type!r}")
    if account_type != "Demo":
        raise NotDemo(f"refusing to trade: the broker reports this account as {account_type!r}, not 'Demo'")


def current_quote(node, session_id, symbol):
    """Subscribe the symbol and wait for its first bid/ask."""
    sub = node.quotes.Subscribe(pb.SubscribeRequest(session_id=session_id, symbol=symbol), metadata=node.md(), timeout=10)
    if not sub.ok:
        raise RuntimeError(f"Subscribe {symbol}: {sub.detail}")
    for _ in range(20):
        ticks = node.quotes.GetTicks(pb.SessionRef(session_id=session_id), metadata=node.md(), timeout=10)
        for q in ticks.quotes:
            if q.symbol == symbol and opt(q, "bid") is not None and opt(q, "ask") is not None:
                return q.bid, q.ask
        time.sleep(0.5)
    raise RuntimeError(f"no quote for {symbol} (is the market open?)")


def price_round(reference):
    """Round prices to as many decimals as the quote shows."""
    decimals = len(repr(reference).split(".")[1]) if "." in repr(reference) else 0
    return lambda x: round(x, decimals)


def show(result, what):
    print(f"{what}: ok={result.ok} accepted={result.accepted} ticket={opt(result, 'position_ticket')} "
          f"retcode={opt(result, 'retcode')} detail={result.detail!r}")
    return result.ok and result.accepted


def show_position(node, ref, ticket):
    for p in node.accounts.ListPositions(ref, metadata=node.md(), timeout=10).positions:
        if p.ticket == ticket:
            print(f"  position {p.ticket} {p.symbol} {p.side} {p.volume} @ {p.open_price} sl={p.sl} tp={p.tp}")
            return
    print(f"  position {ticket} is not in ListPositions")


def position_tickets(node, ref):
    return {p.ticket for p in node.accounts.ListPositions(ref, metadata=node.md(), timeout=10).positions}


def find_opened(node, ref, before, symbol, sl, tp):
    """The ticket of the position this run opened, when the OpenMarket reply did not carry one
    (timed out or interrupted), or None. Only positions that were not there before the order
    count, with the same symbol, side, volume, SL and TP; if several match, the newest. None
    after 5 s means the order was not filled."""
    same = lambda a, b: abs(a - b) <= 1e-9 * max(1.0, abs(b))
    for _ in range(10):
        new = [p for p in node.accounts.ListPositions(ref, metadata=node.md(), timeout=10).positions
               if p.ticket not in before and p.symbol == symbol and p.side == "Buy"
               and same(p.volume, VOLUME) and same(p.sl, sl) and same(p.tp, tp)]
        if new:
            return max(new, key=lambda p: (p.open_time_ms, p.ticket)).ticket
        time.sleep(0.5)
    return None


def main():
    account = account_from_env()
    symbol = env("SYMBOL", "EURUSD")
    node = Node([account.ref], max_lots=VOLUME)
    tickets, sent = [], None  # positions to close; the SL/TP of an order sent but not confirmed
    before = set()  # the account's positions just before the order
    try:
        session_id = node.open_session(account)
        ref = pb.SessionRef(session_id=session_id)
        bid, ask = current_quote(node, session_id, symbol)
        r = price_round(ask)
        print(f"{symbol} bid={bid} ask={ask}")

        require_demo(node, ref)
        before = position_tickets(node, ref)
        sent = (r(ask * 0.99), r(ask * 1.01))
        opened = node.trades.OpenMarket(pb.OpenMarketRequest(
            session_id=session_id, symbol=symbol, buy=True, volume=VOLUME,
            sl=sent[0], tp=sent[1], comment="tickerall demo"), metadata=node.md(), timeout=30)
        if not show(opened, "OpenMarket"):
            sent = None  # refused: nothing was opened
            return
        if not opened.HasField("position_ticket"):
            return  # accepted without a ticket: the cleanup below looks the position up
        ticket = opened.position_ticket
        tickets.append(ticket)  # before clearing `sent`, so a signal in between loses nothing
        sent = None
        show_position(node, ref, ticket)

        require_demo(node, ref)
        modified = node.trades.ModifyPosition(pb.ModifyPositionRequest(
            session_id=session_id, ticket=ticket, sl=r(ask * 0.995), tp=r(ask * 1.02)), metadata=node.md(), timeout=30)
        show(modified, "ModifyPosition")
        show_position(node, ref, ticket)
    except KeyboardInterrupt:
        print("\nstopping")
    except NotDemo as e:
        raise SystemExit(str(e))
    except grpc.RpcError as e:
        raise SystemExit(f"gRPC error: {e.code().name} {e.details()}")
    finally:
        ignore_signals()  # a second Ctrl-C must not cut the cleanup short
        # Close what this run opened. If an order went out without a confirmed ticket
        # (timeout, Ctrl-C), look for the one new position it made; none means no fill.
        try:
            if sent is not None:
                found = find_opened(node, ref, before, symbol, *sent)
                if found is None:
                    print("  unconfirmed order: no new position, nothing was filled")
                else:
                    print(f"  unconfirmed order: found {found}")
                    tickets.append(found)
            for ticket in tickets:
                require_demo(node, ref)
                closed = node.trades.ClosePosition(
                    pb.ClosePositionRequest(session_id=session_id, ticket=ticket), metadata=node.md(), timeout=30)
                show(closed, "ClosePosition")
        except (NotDemo, grpc.RpcError) as e:
            print(f"could not close {tickets}: {e}", file=sys.stderr)
        node.close()


def on_sigterm(signum, frame):
    raise KeyboardInterrupt  # treat like Ctrl-C: close the position and the session


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, on_sigterm)
    main()
