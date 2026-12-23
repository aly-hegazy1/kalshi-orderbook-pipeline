#!/usr/bin/env python3
"""Per-trade markouts from trades.parquet + bbo.parquet (output of build_tables.py).

For each trade, from the resting maker's point of view (formulas from the project plan):
  d          +1 if the taker bought YES, -1 if the taker bought NO
  m_t        mid just BEFORE the trade (last valid quote with ts_ms < trade ts_ms)
  m_t+h      mid h later (last valid quote with ts_ms <= trade ts_ms + h)
  effective  = d * (p - m_t)          what the maker seemed to earn
  realized   = d * (p - m_t+h)        what the maker kept after the price moved
  adverse    = effective - realized = d * (m_t+h - m_t)
All in cents per contract. Horizons: 5 s, 30 s, 5 min.

A trade gets no value at a horizon when the book was unknown (logger reconnecting),
a side of the book was empty, or the market's book stopped updating before t+h
(usually because the market closed).

Usage:
  python3 markouts.py out/2026-11-03/
Writes markouts.parquet (one row per trade) and series_markouts.csv (one row per series).
"""

import sys
from pathlib import Path

import duckdb

HORIZONS = {"5s": 5_000, "30s": 30_000, "5m": 300_000}
MIN_TRADES = 200
CURVE_HORIZONS_S = [1, 2, 5, 10, 20, 30, 60, 120, 300]


def run(day_dir: Path) -> None:
    con = duckdb.connect()
    bbo = (day_dir / "bbo.parquet").as_posix()
    trades = (day_dir / "trades.parquet").as_posix()
    con.execute(f"""
        -- Several book changes can share one millisecond; keep the last one (file order),
        -- so the quote "as of" any time is unambiguous.
        CREATE TABLE q AS
        SELECT ticker, ts_ms, ok, mid, spread FROM (
          SELECT ticker, ts_ms, valid AND bid IS NOT NULL AND ask IS NOT NULL AS ok,
                 (bid + ask) / 2 AS mid, ask - bid AS spread,
                 row_number() OVER () AS rn
          FROM '{bbo}')
        QUALIFY rn = max(rn) OVER (PARTITION BY ticker, ts_ms);
        CREATE TABLE last_q AS SELECT ticker, max(ts_ms) AS last_ts FROM q GROUP BY ticker;
        CREATE TABLE t AS SELECT *, ts_ms - 1 AS pre_ts FROM '{trades}';
    """)
    # Pre-trade mid: strictly before the trade, so the trade's own book changes are excluded.
    con.execute("""
        CREATE TABLE m AS
        SELECT t.*, q.ok AS ok0, q.mid AS mid0, q.spread AS quoted_spread
        FROM t ASOF LEFT JOIN q ON t.ticker = q.ticker AND t.pre_ts >= q.ts_ms
    """)
    for name, h in HORIZONS.items():
        con.execute(f"""
            CREATE OR REPLACE TABLE m AS
            SELECT m.*, CASE WHEN q.ok AND m.ts_ms + {h} <= l.last_ts THEN q.mid END AS mid_{name}
            FROM (SELECT *, ts_ms + {h} AS h_ts FROM m) m
            ASOF LEFT JOIN q ON m.ticker = q.ticker AND m.h_ts >= q.ts_ms
            LEFT JOIN last_q l ON l.ticker = m.ticker
        """)
        con.execute("ALTER TABLE m DROP COLUMN h_ts")
    cols = ",\n".join(
        f"100 * taker_yes * (price - mid_{n}) AS realized_{n},"
        f" 100 * taker_yes * (mid_{n} - mid0) AS adverse_{n}" for n in HORIZONS)
    con.execute(f"""
        CREATE TABLE out AS
        SELECT trade_id, ticker, series, ts_ms, recv_ns, price, count, taker_yes, is_block,
               CASE WHEN ok0 THEN mid0 END AS mid0,
               CASE WHEN ok0 THEN 100 * quoted_spread END AS quoted_spread_c,
               CASE WHEN ok0 THEN 100 * taker_yes * (price - mid0) END AS effective,
               {cols}
        FROM m WHERE NOT is_block
    """)
    con.execute(f"COPY out TO '{(day_dir / 'markouts.parquet').as_posix()}' (FORMAT parquet, COMPRESSION zstd)")

    agg = ",\n".join(
        f"sum(count * realized_{n}) / sum(count) FILTER (WHERE realized_{n} IS NOT NULL) AS realized_{n},"
        f" sum(count * adverse_{n}) / sum(count) FILTER (WHERE adverse_{n} IS NOT NULL) AS adverse_{n}"
        for n in HORIZONS)
    con.execute(f"""
        COPY (
          SELECT series,
                 count(DISTINCT ticker) AS markets,
                 count(*) AS trades,
                 round(sum(count)) AS contracts,
                 count(*) FILTER (WHERE effective IS NOT NULL AND adverse_30s IS NOT NULL) AS trades_scored_30s,
                 sum(count * quoted_spread_c) / sum(count) FILTER (WHERE quoted_spread_c IS NOT NULL) AS quoted_spread,
                 sum(count * effective) / sum(count) FILTER (WHERE effective IS NOT NULL) AS effective,
                 {agg}
          FROM out GROUP BY series
          HAVING count(*) >= {MIN_TRADES}
          ORDER BY contracts DESC
        ) TO '{(day_dir / 'series_markouts.csv').as_posix()}' (HEADER)
    """)
    print(con.execute(f"SELECT * FROM '{(day_dir / 'series_markouts.csv').as_posix()}'").df().round(2).to_string(index=False))

    # Markout curve: average adverse selection (cents/contract) at many horizons, per series.
    curve_rows = []
    for h in CURVE_HORIZONS_S:
        curve_rows.append(con.execute(f"""
            WITH a AS (
              SELECT t.series, t.count, t.taker_yes, t.mid0, t.ok0, t.ts_ms + {h * 1000} AS h_ts, t.ticker
              FROM m t WHERE NOT t.is_block),
            b AS (
              SELECT a.*, q.ok AS okh, q.mid AS midh FROM a
              ASOF LEFT JOIN q ON a.ticker = q.ticker AND a.h_ts >= q.ts_ms)
            SELECT b.series, {h} AS horizon_s,
                   sum(b.count * 100 * b.taker_yes * (b.midh - b.mid0)) / sum(b.count) AS adverse_c,
                   count(*) AS trades_scored
            FROM b JOIN last_q l ON l.ticker = b.ticker
            WHERE b.ok0 AND b.okh AND b.h_ts <= l.last_ts
            GROUP BY b.series HAVING count(*) >= {MIN_TRADES}
        """).fetchall())
    import csv
    with (day_dir / "markout_curve.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["series", "horizon_s", "adverse_c", "trades_scored"])
        for rows in curve_rows:
            writer.writerows(rows)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    run(Path(sys.argv[1]))
