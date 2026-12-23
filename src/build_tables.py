#!/usr/bin/env python3
"""Turn one day of KalshiLogger JSONL into the data-engineer tables.

Writes, for every market in the dump:
  trades.parquet  one row per trade
  bbo.parquet     one row each time a market's best bid or best ask changes
                  (price or size), plus rows marking when the book is unknown

Usage:
  python3 build_tables.py 2026-11-03.jsonl out/2026-11-03/
  python3 build_tables.py 2026-11-03.jsonl.zst out/2026-11-03/   (needs `zstandard`)

How the book is rebuilt
  Kalshi sends a full snapshot of each market's book, then deltas (changes).
  We keep YES bids and NO bids per market. Best YES ask = 1 - best NO bid.
  A market's book is "valid" only after a snapshot. It becomes invalid again
  whenever the logger disconnects or refreshes, until the next snapshot. While
  invalid, bbo rows carry valid=False and empty prices: nobody can know the book.

Timestamps
  recv_ns  when our server received the message (use for anything point-in-time)
  ts_ms    Kalshi's own event time (deltas and trades; snapshots have none, so we
           use the receive time). Markouts use ts_ms so trades and books line up.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

CHUNK = 500_000


def open_lines(path: Path):
    if path.suffix == ".zst":
        import io
        import zstandard

        handle = path.open("rb")
        reader = zstandard.ZstdDecompressor().stream_reader(handle)
        return io.TextIOWrapper(reader, encoding="utf-8")
    return path.open(encoding="utf-8")


def series_of(ticker: str) -> str:
    return ticker.split("-", 1)[0]


class Book:
    """One market's resting bids. yes/no map price -> size."""

    __slots__ = ("yes", "no", "best_yes", "best_no", "valid")

    def __init__(self):
        self.yes: dict[float, float] = {}
        self.no: dict[float, float] = {}
        self.best_yes: float | None = None
        self.best_no: float | None = None
        self.valid = False

    def load(self, yes_levels, no_levels):
        self.yes = {float(p): float(s) for p, s in yes_levels if float(s) > 0}
        self.no = {float(p): float(s) for p, s in no_levels if float(s) > 0}
        self.best_yes = max(self.yes) if self.yes else None
        self.best_no = max(self.no) if self.no else None
        self.valid = True

    def apply(self, side: str, price: float, delta: float):
        levels = self.yes if side == "yes" else self.no
        size = levels.get(price, 0.0) + delta
        if size > 1e-9:
            levels[price] = size
            best = self.best_yes if side == "yes" else self.best_no
            if best is None or price > best:
                best = price
        else:
            levels.pop(price, None)
            best = self.best_yes if side == "yes" else self.best_no
            if best == price:
                best = max(levels) if levels else None
        if side == "yes":
            self.best_yes = best
        else:
            self.best_no = best

    def top(self):
        """(bid, bid_size, ask, ask_size) in dollars; None where a side is empty."""
        bid = self.best_yes
        bid_size = self.yes[bid] if bid is not None else None
        if self.best_no is not None:
            ask = round(1.0 - self.best_no, 4)
            ask_size = self.no[self.best_no]
        else:
            ask = ask_size = None
        return bid, bid_size, ask, ask_size

    def invalidate(self):
        self.yes.clear()
        self.no.clear()
        self.best_yes = self.best_no = None
        self.valid = False


BBO_SCHEMA = pa.schema([
    ("ticker", pa.string()), ("series", pa.string()),
    ("ts_ms", pa.int64()), ("recv_ns", pa.int64()),
    ("valid", pa.bool_()),
    ("bid", pa.float64()), ("bid_size", pa.float64()),
    ("ask", pa.float64()), ("ask_size", pa.float64()),
    ("source", pa.string()),  # snapshot | delta | invalidated
])
TRADE_SCHEMA = pa.schema([
    ("trade_id", pa.string()), ("ticker", pa.string()), ("series", pa.string()),
    ("ts_ms", pa.int64()), ("recv_ns", pa.int64()),
    ("price", pa.float64()),        # YES price in dollars
    ("count", pa.float64()),        # contracts
    ("taker_yes", pa.int8()),       # d: +1 taker bought YES, -1 taker bought NO
    ("is_block", pa.bool_()),
])


class Writer:
    def __init__(self, path: Path, schema: pa.Schema):
        self.schema = schema
        self.cols = {name: [] for name in schema.names}
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")
        self.rows = 0

    def add(self, row: tuple):
        for name, value in zip(self.schema.names, row):
            self.cols[name].append(value)
        self.rows += 1
        if len(self.cols[self.schema.names[0]]) >= CHUNK:
            self.flush()

    def flush(self):
        if not self.cols[self.schema.names[0]]:
            return
        self.writer.write_table(pa.table(self.cols, schema=self.schema))
        self.cols = {name: [] for name in self.schema.names}

    def close(self):
        self.flush()
        self.writer.close()


def build(src: Path, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    bbo = Writer(out_dir / "bbo.parquet", BBO_SCHEMA)
    trades = Writer(out_dir / "trades.parquet", TRADE_SCHEMA)
    books: dict[str, Book] = {}
    last_top: dict[str, tuple] = {}
    stats = {"lines": 0, "snapshots": 0, "deltas": 0, "deltas_without_book": 0,
             "trades": 0, "invalidations": 0, "crossed_quotes": 0}

    def emit(ticker, ts_ms, recv_ns, source):
        book = books[ticker]
        top = book.top() if book.valid else (None, None, None, None)
        key = (book.valid,) + top
        if last_top.get(ticker) == key:
            return
        last_top[ticker] = key
        bid, bid_size, ask, ask_size = top
        if bid is not None and ask is not None and bid >= ask:
            stats["crossed_quotes"] += 1
        bbo.add((ticker, series_of(ticker), ts_ms, recv_ns, book.valid,
                 bid, bid_size, ask, ask_size, source))

    with open_lines(src) as lines:
        for line in lines:
            stats["lines"] += 1
            record = json.loads(line)
            kind = record.get("kind")
            recv_ns = record["recv_ts"]
            if kind == "session":
                # Any refresh/disconnect: the books we hold may no longer be current.
                if record.get("event") != "connected":
                    recv_ms = recv_ns // 1_000_000
                    for ticker, book in books.items():
                        if book.valid:
                            book.invalidate()
                            stats["invalidations"] += 1
                            emit(ticker, recv_ms, recv_ns, "invalidated")
                continue
            if kind != "msg":
                continue
            envelope = record["msg"]
            mtype = envelope.get("type")
            body = envelope.get("msg") or {}
            ticker = body.get("market_ticker")
            if mtype == "orderbook_snapshot":
                book = books.setdefault(ticker, Book())
                book.load(body.get("yes_dollars_fp") or [], body.get("no_dollars_fp") or [])
                stats["snapshots"] += 1
                emit(ticker, recv_ns // 1_000_000, recv_ns, "snapshot")
            elif mtype == "orderbook_delta":
                book = books.setdefault(ticker, Book())
                stats["deltas"] += 1
                if not book.valid:
                    stats["deltas_without_book"] += 1
                    continue
                book.apply(body["side"], float(body["price_dollars"]), float(body["delta_fp"]))
                emit(ticker, body["ts_ms"], recv_ns, "delta")
            elif mtype == "trade":
                stats["trades"] += 1
                side = body.get("taker_outcome_side") or body.get("taker_side")
                trades.add((
                    body["trade_id"], ticker, series_of(ticker), body["ts_ms"], recv_ns,
                    float(body["yes_price_dollars"]), float(body["count_fp"]),
                    1 if side == "yes" else -1, bool(body.get("is_block_trade")),
                ))

    bbo.close()
    trades.close()
    stats.update({"bbo_rows": bbo.rows, "trade_rows": trades.rows, "markets": len(books)})
    (out_dir / "build_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    return stats


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    print(json.dumps(build(Path(sys.argv[1]), Path(sys.argv[2])), indent=2))
