from __future__ import annotations

import argparse
import shutil
from pathlib import Path

CORE_REQUIRED = [
    "bought_deploy_txs.jsonl.gz",
    "bought_deploy_txs_index.parquet",
    "bought_deployers_activity.parquet",
    "not_bought_deploy_txs.jsonl.gz",
    "not_bought_deploy_txs_index.parquet",
    "not_bought_deployers_activity.parquet",
    "5brv79e_activity.parquet",
    "5brv79e_activity_txs.jsonl.gz",
    "5brv79e_activity_txs_index.parquet",
]

BACKTEST_REQUIRED = [
    "pumpfun_trades.parquet",
    "mcap_candles.parquet",
]

JITO_OPTIONAL = [
    "jito_bundles.parquet",
    "jito_bundle_transactions.parquet",
    "jito_bundle_tippers.parquet",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument(
        "--stage", choices=["core", "backtest", "all"], default="all"
    )
    parser.add_argument("--min-free-gib", type=float, default=20)
    args = parser.parse_args()
    required = list(CORE_REQUIRED)
    if args.stage in {"backtest", "all"}:
        required += BACKTEST_REQUIRED
    missing = [name for name in required if not (args.data_root / name).exists()]
    free_gib = shutil.disk_usage(args.data_root).free / 2**30
    print(f"data_root={args.data_root.resolve()}")
    print(f"free_gib={free_gib:.1f}")
    print(f"missing_required={missing}")
    print(
        "jito_optional_missing="
        f"{[name for name in JITO_OPTIONAL if not (args.data_root/name).exists()]}"
    )
    if free_gib < args.min_free_gib:
        raise SystemExit(f"Need at least {args.min_free_gib:.1f} GiB free")
    if missing:
        raise SystemExit("Required inputs are not ready")


if __name__ == "__main__":
    main()

