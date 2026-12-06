"""Stream every tick of one or more symbols to stdout until Ctrl-C.

    SYMBOLS=EURUSD,GBPUSD python ticks.py

The grant is renewed in place, so the stream runs for as long as you leave it.
"""

from datetime import datetime, timezone

import grpc

from node_client import Node, account_from_env, env, opt, pb


def main():
    account = account_from_env()
    symbols = [s.strip() for s in env("SYMBOLS", env("SYMBOL", "EURUSD")).split(",") if s.strip()]
    node = Node([account.ref])
    stream = None
    try:
        session_id = node.open_session(account)
        stream = node.quotes.StreamTicks(
            pb.StreamTicksRequest(session_id=session_id, symbols=symbols), metadata=node.md()
        )
        node.track(stream)
        print(f"Streaming {', '.join(symbols)} (Ctrl-C to stop)")
        for tick in stream:
            at = datetime.fromtimestamp(tick.node_time_ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]
            bid, ask = opt(tick, "bid"), opt(tick, "ask")
            print(f"{at} #{tick.seq} {tick.symbol} bid={bid} ask={ask}", flush=True)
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
