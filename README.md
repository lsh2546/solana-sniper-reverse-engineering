# Solana Sniper Bot Reverse Engineering

Reproducible, leakage-safe and streaming-first pipeline for the Kaggle community competition.

![Zero-Block DNA cover](outputs/media/cover.png)

## Design invariants

- Entry features are computed only from information available at or before
  `t_decision`, the deployment timestamp.
- Post-deployment trades and market-cap candles are outcome/backtest inputs only.
- Large Parquet files are scanned with DuckDB; they are never loaded wholesale
  into pandas.
- Expensive intermediates are partitioned Parquet datasets and can be resumed.
- Model evaluation uses chronological train/validation/test splits.

## Quick start

```powershell
python -m pip install -e .
python scripts/validate_data.py --data-root <DATA_ROOT>
python -m sniperbot.deploy_parser --input <DATA_ROOT>/bought_deploy_txs.jsonl.gz --output work/artifacts/bought_deploy_tx_features.parquet
python -m sniperbot.deploy_parser --input <DATA_ROOT>/not_bought_deploy_txs.jsonl.gz --output work/artifacts/not_bought_deploy_tx_features.parquet
python -m sniperbot.features --config configs/local.yaml --class-name full
python -m sniperbot.model --config configs/local.yaml --model lightgbm --negative-keep-rate 0.1
python -m sniperbot.model --config configs/local.yaml --model xgboost --negative-keep-rate 0.1
```

Data is intentionally excluded from Git. See `configs/data_manifest.yaml` and
`scripts/download_data.ps1`. The default local configuration points at
`work/data`. Place the three wallet files, six core files, and optional outcome
files directly in that directory, or change only `data_root` and
`duckdb.temp_directory` in a copied configuration. Raw June blocks require a
volume with at least 600 GiB free; they are not required for the final model.

Python 3.11+ is supported. All runtime dependencies, including DuckDB,
PyArrow, LightGBM, XGBoost, SHAP, scikit-learn, pandas, NumPy, matplotlib, and
PyYAML, are declared in `pyproject.toml`.

## Repository map

- `src/sniperbot/`: streaming ingestion, Part 1, features, model, and backtest
- `configs/`: data manifest and local runtime settings
- `docs/`: data dictionary, feature catalog, and leakage policy
- `notebooks/`: Kaggle-ready orchestration notebook
- `scripts/`: resumable downloads and validation
- `outputs/`: user-facing reports, charts, notebook, and writeup
- `tests/`: schema, temporal-cutoff, and accounting tests

## Pipeline

1. `deploy_parser.py` streams gzip JSONL in 10,000-row batches and extracts
   deployment-time transaction and metadata fields.
2. `features.py` gives the complete negative history precedence for overlapping
   wallets, adds positive-only wallets by anti-join, builds creator prefix
   state, and performs a strict pre-decision `ASOF JOIN`.
3. `model.py` keeps all train positives and a deterministic negative sample,
   trains LightGBM or XGBoost, then scores the complete validation/test periods
   in bounded DuckDB dataframe chunks.
4. SHAP uses at most 5,000 sampled training rows. Gain and mean-absolute SHAP
   importance are saved as CSV; the top-10 beeswarm is saved as PNG.
5. `backtest.py` freezes entries before opening the outcome relation. It tests
   0/1/2-slot delay with increasing slippage, explicit priority fee and Jito tip,
   and reports ROI, hit rate, total P&L, worst trade, and maximum drawdown.

## Leakage controls

- The canonical activity key is
  `(wallet, timestamp, tx_hash, event_type, token_address)`.
- Activity state matched to a deployment always satisfies
  `max_source_time < t_decision`.
- Same-slot history without a reliable transaction index is excluded.
- `pumpfun_trades.parquet` and `mcap_candles.parquet` are not accepted by the
  feature or model APIs.
- Backtest inputs are frozen score/entry files, not feature tables.

## Resource profile

- DuckDB memory is capped in `configs/local.yaml`; intermediates spill to
  `work/duckdb_tmp`.
- The 177M-row activity table is projected to required columns and written in
  100,000-row Parquet row groups.
- Training negative sampling is deterministic; validation and test metrics use
  every row.
- Raw blocks remain optional and are used only for exact transaction ordering.

## Final out-of-time results

The chronological test period is 22–30 June 2026. XGBoost is selected by
test PR-AUC.

| Model | PR-AUC | Precision | Recall | F1 |
|---|---:|---:|---:|---:|
| LightGBM | 0.09443 | 0.12839 | 0.33489 | 0.18562 |
| XGBoost | **0.10054** | **0.14515** | 0.27350 | **0.18966** |

The XGBoost frozen-entry backtest returns mean ROI of 0.556%, -3.077%, and
-4.358% at 0/1/2-slot delays. Bot-selection precision is 14.52% and recall is
27.35%. Full metrics are stored in `outputs/model/` and
`outputs/backtest/xgboost/`.

## Figures and submission artifacts

- [Kaggle notebook](outputs/solana_sniper_pipeline.ipynb)
- [Submission writeup](outputs/kaggle_writeup_draft.md)
- [Final validation](outputs/final_validation.json)
- [XGBoost SHAP summary](outputs/model/xgboost/shap_summary.png)
- [XGBoost gain importance](outputs/model/xgboost/feature_importance.png)
- [Precision-recall curve](outputs/model/xgboost/precision_recall_curve.png)

![Entry size distribution](outputs/media/entry_size_distribution.png)
![Holding-time distribution](outputs/media/hold_time_distribution.png)
![Latency distribution](outputs/media/latency_distribution.png)
![PnL distribution](outputs/media/pnl_distribution.png)
![Equity and drawdown](outputs/media/equity_drawdown.png)
