#!/usr/bin/env python3
"""Check bbo.parquet against Kalshi's own quotes.

Kalshi also publishes a 'ticker' message with its best bid and ask. This compares
every one of those messages with the quote we rebuilt for the same market and time.

Usage:
  python3 validate_tables.py 2026-11-03.jsonl.zst out/2026-11-03/
Prints the result and writes validation.json next to the tables.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pyarrow as pa

from build_tables import open_lines

WINDOW_MS = 100


def load_ticker_quotes(src: Path) -> pa.Table:
    rows = {"ticker": [], "ts_ms": [], "k_bid": [], "k_ask": []}
    with open_lines(src) as lines:
        for line in lines:
            if '"type":"ticker"' not in line:
                continue
            m = json.loads(line)["msg"]["msg"]
            rows["ticker"].append(m["market_ticker"])
            rows["ts_ms"].append(m["ts_ms"])
            rows["k_bid"].append(float(m["yes_bid_dollars"]))
            rows["k_ask"].append(float(m["yes_ask_dollars"]))
    return pa.table(rows)


def validate(src: Path, day_dir: Path) -> dict:
    con = duckdb.connect()
    con.register("ticker_msgs", load_ticker_quotes(src))
    con.execute(f"""
        CREATE TABLE k AS SELECT row_number() OVER () AS id, * FROM ticker_msgs;
        CREATE TABLE b AS
        SELECT *, row_number() OVER () AS rn FROM '{(day_dir / "bbo.parquet").as_posix()}';
        -- Several book changes can share one millisecond. Keep the last one (file order).
        -- Without this, the join below picks an arbitrary one and reports false mismatches.
        CREATE TABLE last_in_ms AS
        SELECT * FROM b QUALIFY rn = max(rn) OVER (PARTITION BY ticker, ts_ms);
        -- Kalshi sends 0 / 1 for an empty side; our table leaves it empty.
        CREATE TABLE j AS
        SELECT k.*, q.valid,
               coalesce(q.bid, 0) = k.k_bid AND coalesce(q.ask, 1) = k.k_ask AS same
        FROM k ASOF LEFT JOIN last_in_ms q ON k.ticker = q.ticker AND k.ts_ms >= q.ts_ms;
    """)
    total, scorable, exact, unknown = con.execute("""
        SELECT count(*), count(*) FILTER (WHERE valid),
               count(*) FILTER (WHERE valid AND same),
               count(*) FILTER (WHERE valid IS NULL OR NOT valid)
        FROM j""").fetchone()
    # Of the scorable quotes, how many appear in our book within WINDOW_MS either side?
    near = con.execute(f"""
        WITH spans AS (
          SELECT *, lead(ts_ms, 1, 9000000000000000) OVER (PARTITION BY ticker ORDER BY rn) AS until_ms
          FROM b)
        SELECT count(DISTINCT j.id)
        FROM j JOIN spans s ON s.ticker = j.ticker AND s.valid
         AND s.ts_ms <= j.ts_ms + {WINDOW_MS} AND s.until_ms >= j.ts_ms - {WINDOW_MS}
         AND coalesce(s.bid, 0) = j.k_bid AND coalesce(s.ask, 1) = j.k_ask
        WHERE j.valid""").fetchone()[0]
    return {
        "ticker_msgs": total,
        "scorable": scorable,
        "book_unknown": unknown,
        "exact_match": exact,
        "exact_match_rate": round(exact / scorable, 5) if scorable else None,
        f"match_within_{WINDOW_MS}ms": near,
        f"match_within_{WINDOW_MS}ms_rate": round(near / scorable, 5) if scorable else None,
    }


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    result = validate(Path(sys.argv[1]), Path(sys.argv[2]))
    (Path(sys.argv[2]) / "validation.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
