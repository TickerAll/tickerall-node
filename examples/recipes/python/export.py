"""Write candles, closed positions and deals to CSV files.

    SYMBOL=EURUSD TIMEFRAME=H1 HOURS=72 python export.py

Writes candles_<SYMBOL>_<TIMEFRAME>.csv, closed_positions.csv and deals.csv into OUT_DIR
(default: the current folder). Times ending in _ms are broker time, epoch milliseconds.
"""

import csv
import os
import time

import grpc

from node_client import Node, account_from_env, env, error_code, pb


def write_csv(path, rows, fields):
    with open(path, "w", newline="") as f:
        out = csv.writer(f)
        out.writerow(fields)
        for row in rows:
            out.writerow([getattr(row, name) for name in fields])
    print(f"{path}: {len(rows)} rows")


def get_candles(node, request):
    # The symbol list can still be loading right after the session opens: retry a few times.
    for attempt in range(5):
        try:
            return node.candles.GetCandles(request, metadata=node.md(), timeout=60).candles
        except grpc.RpcError as e:
            if error_code(e) != "HISTORY_UNAVAILABLE" or attempt == 4:
                raise
            time.sleep(3)


def main():
    account = account_from_env()
    symbol = env("SYMBOL", "EURUSD")
    timeframe = env("TIMEFRAME", "H1")
    hours = float(env("HOURS", "24"))
    out_dir = env("OUT_DIR", ".")
    os.makedirs(out_dir, exist_ok=True)

    node = Node([account.ref], read_only=True)
    try:
        session_id = node.open_session(account)
        ref = pb.SessionRef(session_id=session_id)

        candles = get_candles(node, pb.GetCandlesRequest(
            session_id=session_id, symbol=symbol, timeframe=timeframe, hours=hours))
        write_csv(os.path.join(out_dir, f"candles_{symbol}_{timeframe}.csv"), candles,
                  ["timestamp", "open", "high", "low", "close", "volume"])

        closed = node.history.ListHistoryPositions(ref, metadata=node.md(), timeout=30).positions
        write_csv(os.path.join(out_dir, "closed_positions.csv"), closed,
                  ["position_id", "symbol", "side", "volume", "open_price", "close_price", "open_time_ms",
                   "close_time_ms", "profit", "swap", "commission", "deal_count"])

        deals = node.history.ListHistoryDeals(ref, metadata=node.md(), timeout=30).deals
        write_csv(os.path.join(out_dir, "deals.csv"), deals,
                  ["ticket", "symbol", "entry", "action", "volume", "price", "stop_loss", "take_profit",
                   "time_ms", "related_ticket"])
    except grpc.RpcError as e:
        raise SystemExit(f"gRPC error: {e.code().name} {e.details()}")
    finally:
        node.close()


if __name__ == "__main__":
    main()
