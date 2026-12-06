"""Print live position, account and pending-order events until Ctrl-C.

    python events.py

The stream starts with the current state (every open position as "opened", the account,
the order book), then sends one event per change.
"""

import grpc

from node_client import Node, account_from_env, opt, pb

KINDS = {pb.POSITION_EVENT_KIND_OPENED: "opened", pb.POSITION_EVENT_KIND_UPDATED: "changed",
         pb.POSITION_EVENT_KIND_CLOSED: "closed"}


def show(event):
    kind = event.WhichOneof("event")
    if kind == "position":
        p, what = event.position.position, KINDS.get(event.position.kind, "?")
        if event.position.kind == pb.POSITION_EVENT_KIND_CLOSED:
            return f"position {what}: {p.ticket}"  # a close carries only the ticket
        return f"position {what}: {p.ticket} {p.symbol} {p.side} {p.volume} @ {p.open_price} sl={p.sl} tp={p.tp}"
    if kind == "account":
        a = event.account
        return (f"account: balance={opt(a, 'balance')} equity={opt(a, 'equity')} "
                f"margin={opt(a, 'margin_used')} free={opt(a, 'free_margin')}")
    if kind == "orders":
        lines = [f"orders: {len(event.orders.orders)} pending"]
        for o in event.orders.orders:
            lines.append(f"  {o.ticket} {o.symbol} type={o.order_type} {o.volume} @ {o.price} sl={o.sl} tp={o.tp}")
        return "\n".join(lines)
    return f"unknown event {kind}"


def main():
    account = account_from_env()
    node = Node([account.ref])
    stream = None
    try:
        session_id = node.open_session(account)
        # All three kinds (positions, account, orders); set the flags to pick fewer.
        stream = node.accounts.StreamEvents(pb.StreamEventsRequest(session_id=session_id), metadata=node.md())
        node.track(stream)
        print("Streaming account events (Ctrl-C to stop)")
        for event in stream:
            print(f"#{event.seq} {show(event)}", flush=True)
        print("stream ended")
    except grpc.RpcError as e:
        if e.code() != grpc.StatusCode.CANCELLED:
            raise SystemExit(f"stream ended: {e.code().name} {e.details()}")
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        if stream is not None:
            stream.cancel()
        node.close()


if __name__ == "__main__":
    main()
