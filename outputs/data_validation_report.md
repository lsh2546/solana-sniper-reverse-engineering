# Data validation report

Generated 2026-07-27.

## Wallet activity

| File | Bytes | Rows | SHA-256 | Status |
|---|---:|---:|---|---|
| `5brv79e_activity.parquet` | 12,535,961 | 87,007 | `631594b81b5245b510cf1aff9e5630d371359d5fdcac9f46e258cd781f6780f4` | valid |
| `5brv79e_activity_txs.jsonl.gz` | 91,781,848 | 87,006 | `3befb560f2ee838c0c6dcba8b1e1c6d0705a58f2fcd5eaaf4ed33649879d6e6a` | valid; 0 malformed JSON |
| `5brv79e_activity_txs_index.parquet` | 6,766,577 | 87,006 | `8a88fe22c37b8d04d5bcd45d2295ce8e3725c47f6b7621b106f70b027cb6ffb5` | valid |

Observed UTC range: 2026-03-12 08:54:23 through 2026-06-30 23:29:25.

## Positive class

The Kaggle ZIP was unavailable because Kaggle reported that competition data
compression was still in progress. The files were instead extracted by
streaming only the first three members of the official 41.5GB TAR and closing
the connection immediately after the third member.

| File | Bytes | Rows | SHA-256 | Status |
|---|---:|---:|---|---|
| `bought_deploy_txs.jsonl.gz` | 50,815,788 | 15,927 | `7e8330baec69008d0271a8f153bd01bd819f1f29284e878b22c342a5535bff69` | valid; 0 malformed JSON |
| `bought_deploy_txs_index.parquet` | 1,947,279 | 15,927 | `48c949e9bf3602c85cb4f19cea0eb093b112f9da03444289b069567a6a79850f` | valid |
| `bought_deployers_activity.parquet` | 656,959,815 | 4,912,125 | `1e76adf33430229313f9247d18e373c122982c8a51c372b807781b7fc29c8d3e` | valid |

## Preliminary Part 1

- Unique tokens bought: 16,163 across all launchpads.
- Matched pump.fun deployment/buy pairs: 15,927.
- Median entry size: 2.4691 SOL; mean: 9.3426 SOL.
- Median observed hold: 6 seconds; mean: 10.62 seconds.
- Median deployment-to-buy latency: 0 seconds and 0 slots.
- Zero-block share: 79.63%.
- Multi-transaction exit share: 96.58%.
- Observed fee-adjusted hit rate: 64.72%.

The P&L values are wallet cash-flow observations, not yet the final competition
backtest. In-block transaction order requires June blocks, while bundle status
requires Jito supplements.

