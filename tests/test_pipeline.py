"""End-to-end checks on a tiny made-up message file, so no market data is needed."""

import json
import sys
from pathlib import Path

import duckdb
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from build_tables import Book, build  # noqa: E402
from markouts import run  # noqa: E402
from validate_tables import validate  # noqa: E402

MKT = "KXTEST-1"


def msg(kind, ts_ms, **body):
    return {"kind": "msg", "recv_ts": (ts_ms + 5) * 1_000_000,
            "msg": {"type": kind, "msg": {"market_ticker": MKT, "ts_ms": ts_ms, **body}}}


def delta(ts_ms, side, price, size):
    return msg("orderbook_delta", ts_ms, side=side, price_dollars=price, delta_fp=size)


def query(sql):
    return duckdb.connect().execute(sql).fetchall()


def write(tmp_path, records):
    path = tmp_path / "day.jsonl"
    path.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records))
    return path


def snapshot(ts_ms):
    return msg("orderbook_snapshot", ts_ms,
               yes_dollars_fp=[["0.4000", "10"], ["0.3900", "5"]],
               no_dollars_fp=[["0.5800", "7"]])


def test_best_ask_comes_from_best_no_bid():
    book = Book()
    book.load([["0.40", "10"]], [["0.58", "7"], ["0.50", "1"]])
    assert book.top() == (0.40, 10.0, 0.42, 7.0)


def test_removing_the_best_level_falls_back_to_the_next_one():
    book = Book()
    book.load([["0.40", "10"], ["0.39", "5"]], [])
    book.apply("yes", 0.40, -10)
    assert book.top()[:2] == (0.39, 5.0)
    assert book.top()[2:] == (None, None)


def test_book_is_unknown_after_a_disconnect(tmp_path):
    src = write(tmp_path, [
        snapshot(1_000),
        {"kind": "session", "recv_ts": 2_000 * 1_000_000, "event": "disconnected"},
        delta(3_000, "yes", "0.4100", "3"),   # no snapshot yet, so it must be skipped
        snapshot(4_000),
    ])
    stats = build(src, tmp_path / "out")
    rows = query(f"SELECT valid, bid, source FROM '{tmp_path}/out/bbo.parquet'")
    assert rows == [(True, 0.40, "snapshot"), (False, None, "invalidated"), (True, 0.40, "snapshot")]
    assert stats["deltas_without_book"] == 1


def test_validation_uses_the_last_change_in_a_millisecond(tmp_path):
    src = write(tmp_path, [
        snapshot(1_000),
        delta(2_000, "yes", "0.4100", "3"),
        delta(2_000, "yes", "0.4150", "3"),   # same millisecond, and this one is current
        msg("ticker", 2_000, yes_bid_dollars="0.4150", yes_ask_dollars="0.4200"),
    ])
    build(src, tmp_path / "out")
    result = validate(src, tmp_path / "out")
    assert result["scorable"] == 1
    assert result["exact_match_rate"] == 1.0


def test_markouts_use_the_mid_from_before_the_trade(tmp_path, monkeypatch):
    monkeypatch.setattr("markouts.MIN_TRADES", 1)
    trade = msg("trade", 2_000, trade_id="t1", yes_price_dollars="0.4200", count_fp="7",
                taker_outcome_side="yes", is_block_trade=False)
    src = write(tmp_path, [
        snapshot(1_000),                      # bid 0.40, ask 0.42, mid 0.41
        delta(2_000, "no", "0.5800", "-7"),   # the trade takes the 0.42 ask...
        delta(2_000, "no", "0.5600", "4"),    # ...and the next ask is 0.44
        trade,
        delta(6_000, "yes", "0.4200", "5"),   # mid is 0.43 five seconds later
        delta(400_000, "yes", "0.4200", "1"),
    ])
    out = tmp_path / "out"
    build(src, out)
    run(out)
    [(mid0, effective, adverse, realized)] = query(
        f"SELECT mid0, effective, adverse_5s, realized_5s FROM '{out}/markouts.parquet'")
    assert mid0 == pytest.approx(0.41)
    assert effective == pytest.approx(1.0)    # maker seemed to earn 1 cent
    assert adverse == pytest.approx(2.0)      # then the price moved 2 cents against them
    assert realized == pytest.approx(-1.0)    # so they lost 1 cent
