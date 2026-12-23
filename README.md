# Kalshi Order Book Pipeline

Rebuilds Kalshi's order books from raw exchange messages, saves clean trade and quote tables, checks them against Kalshi's own quotes, and measures how the price moves after each trade.

**One full day (November 3, 2026):**

| | |
|---|---|
| Raw messages read | 2,486,826 |
| Quote changes written | 454,225 |
| Trades written | 59,899 |
| Time to build the tables | about 11 seconds on a laptop |
| Rebuilt quotes that match Kalshi's own | **99.86%** of 65,703 |
| Match within 100 ms | all but 1 |

## How it works

```mermaid
flowchart LR
    raw["Raw messages<br/>(JSONL, 1 GB for this day)"] --> build["build_tables.py<br/>rebuild every order book"]
    build --> trades["trades.parquet"]
    build --> bbo["bbo.parquet<br/>best bid and ask"]
    raw --> check["validate_tables.py<br/>compare with Kalshi's quotes"]
    bbo --> check
    trades --> mark["markouts.py<br/>DuckDB SQL"]
    bbo --> mark
    mark --> out["Cost per trade,<br/>by market type"]
```

1. **`src/build_tables.py`** streams the raw file. Kalshi sends a full snapshot of each market's book, then a stream of changes. The script applies every change and writes a row whenever the best bid or ask moves.
2. **`src/validate_tables.py`** compares the rebuilt quotes with the quotes Kalshi publishes separately.
3. **`src/markouts.py`** finds the price just before each trade and 5 seconds, 30 seconds, and 5 minutes after it. This shows how much of the spread the person quoting actually kept.

## Design choices

- **Unknown is not guessed.** When the logger disconnects, every book is marked invalid until its next snapshot. Books were reset 3,450 times on this day, and those gaps are never filled in.
- **No looking ahead.** The "before" price is the last quote strictly before the trade's millisecond, so a trade never sees its own effect.
- **Ties are handled on purpose.** Several book changes can share one millisecond, and only the last one is current. My first validation script missed this and reported a 92.5% match. The tables were right and the check was wrong. Fixing the join gave 99.86%.

## Results for this day

Cents per contract, for the five most traded series. "Adverse" is how far the price moved against the person quoting. "Kept" is what was left of the spread.

| Series | Trades | Spread earned | Adverse, 5 s | Kept, 5 s |
|---|---:|---:|---:|---:|
| KXBTC15M | 44,023 | 0.48 | 0.47 | 0.04 |
| KXGOVCA | 452 | 0.17 | 0.11 | 0.06 |
| KXBALANCEPOWERCOMBO | 905 | 0.23 | 0.01 | 0.21 |
| KXXRP15M | 3,537 | 1.89 | 1.20 | 0.89 |
| KXHYPE15M | 1,586 | 0.81 | 1.55 | -0.65 |

This is one day, and most series here have only one or two markets, so it shows that the pipeline works. It is not a conclusion about Kalshi. Adverse and kept don't always add up exactly to the spread, because a trade is left out of a column when its price is unknown. Full output is in [`results/2026-11-03`](results/2026-11-03).

## Run it

Needs Python 3.10 or newer.

```bash
pip install -r requirements.txt
python -m pytest        # 5 tests on made-up messages, no download needed

# One day of raw data (81 MB), from the team's data repo
gh release download data-2026-11-03 --repo sams222/kalshi-data --dir data

python src/build_tables.py data/2026-11-03.jsonl.zst out/2026-11-03/
python src/validate_tables.py data/2026-11-03.jsonl.zst out/2026-11-03/
python src/markouts.py out/2026-11-03/
```

## Credits

- **Sam Strugger** ([@sams222](https://github.com/sams222)) wrote the logger that collected the raw data.
- This is my version of the data engineering part of a five-person CUNY Tech Prep project (Fall 2026). The team's final study, which covers 41 days and tests quoting strategies, has its own version of these steps: [Kalshi-Liquidity-Project](https://github.com/sams222/Kalshi-Liquidity-Project).
- I built this with AI help.
