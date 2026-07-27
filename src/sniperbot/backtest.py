"""Frozen-score, slot-aware backtest with strict outcome isolation."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb

from .config import load_config
from .db import connect, parquet_scan


@dataclass(frozen=True)
class ExecutionScenario:
    slot_delay: int
    priority_fee_sol: float = 0.0003
    tip_sol: float = 0.0002
    slippage_bps: float = 100.0
    position_sol: float = 1.0
    exit_horizon_seconds: int = 60


@dataclass(frozen=True)
class TradeSchema:
    token: str = "token_address"
    timestamp: str = "block_time"
    slot: str = "block_slot"
    price_sol: str = "price_sol"


DEFAULT_SCENARIOS = (
    ExecutionScenario(0, slippage_bps=100),
    ExecutionScenario(1, slippage_bps=200),
    ExecutionScenario(2, slippage_bps=300),
)


def _safe_identifier(value: str) -> str:
    if not value.replace("_", "").isalnum():
        raise ValueError(f"Unsafe identifier: {value}")
    return value


def freeze_entries(scores: Path, threshold: float, output: Path) -> None:
    """Persist entry decisions before opening an outcome relation."""
    con = duckdb.connect()
    output.parent.mkdir(parents=True, exist_ok=True)
    target = output.resolve().as_posix().replace("'", "''")
    con.execute(
        f"""
        COPY (
          SELECT token_address, t_decision, score,
                 (score >= {float(threshold)})::BOOLEAN AS enter
          FROM {parquet_scan(scores)}
        ) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )


def simulate(
    con,
    frozen_entries: Path,
    deployments: Path,
    trades: Path,
    schema: TradeSchema,
    scenario: ExecutionScenario,
    output: Path,
) -> None:
    """Use first feasible trade at/after delayed slot and a fixed time exit."""
    token = _safe_identifier(schema.token)
    timestamp = _safe_identifier(schema.timestamp)
    slot = _safe_identifier(schema.slot)
    price = _safe_identifier(schema.price_sol)
    target = output.resolve().as_posix().replace("'", "''")
    total_fixed_fee = scenario.priority_fee_sol + scenario.tip_sol
    entry_multiplier = 1 + scenario.slippage_bps / 10_000
    con.execute(
        f"""
        COPY (
          WITH candidates AS (
            SELECT e.token_address, e.t_decision, e.score,
                   d.decision_slot + {scenario.slot_delay} AS target_slot
            FROM {parquet_scan(frozen_entries)} e
            JOIN {parquet_scan(deployments)} d USING (token_address)
            WHERE e.enter
          ),
          entries AS (
            SELECT c.*,
                   min(t.{timestamp}) AS entry_time,
                   min_by(try_cast(t.{price} AS DOUBLE),
                          (t.{slot}, t.{timestamp})) AS raw_entry_price
            FROM candidates c
            JOIN {parquet_scan(trades)} t
              ON t.{token} = c.token_address
             AND t.{slot} >= c.target_slot
            GROUP BY ALL
          ),
          exits AS (
            SELECT e.*,
                   max(t.{timestamp}) AS exit_time,
                   max_by(try_cast(t.{price} AS DOUBLE),
                          t.{timestamp}) AS raw_exit_price
            FROM entries e
            JOIN {parquet_scan(trades)} t
              ON t.{token} = e.token_address
             AND t.{timestamp} >= e.entry_time
             AND t.{timestamp}
                 <= e.entry_time + {scenario.exit_horizon_seconds}
            GROUP BY ALL
          )
          SELECT *,
                 raw_entry_price * {entry_multiplier} AS entry_price,
                 raw_exit_price
                   / nullif(raw_entry_price * {entry_multiplier}, 0) - 1
                   AS gross_roi,
                 {scenario.position_sol}
                   * (raw_exit_price
                      / nullif(raw_entry_price * {entry_multiplier}, 0) - 1)
                   - {total_fixed_fee} AS pnl_sol
          FROM exits
        ) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )


def summarize(con, path: Path) -> dict:
    row = con.execute(
        """
        WITH equity AS (
          SELECT *,
                 sum(pnl_sol) OVER (
                   ORDER BY entry_time, token_address
                 ) AS equity
          FROM read_parquet(?)
        ),
        drawdowns AS (
          SELECT *,
                 max(equity) OVER (
                   ORDER BY entry_time, token_address
                 ) - equity AS drawdown
          FROM equity
        )
        SELECT count(*),
               avg((pnl_sol > 0)::INT),
               avg(gross_roi),
               median(gross_roi),
               sum(pnl_sol),
               min(pnl_sol),
               max(drawdown)
        FROM drawdowns
        """,
        [str(path)],
    ).fetchone()
    return dict(
        zip(
            [
                "trades", "hit_rate", "mean_roi", "median_roi",
                "total_pnl_sol", "worst_trade_sol", "max_drawdown_sol"
            ],
            row,
        )
    )


def selection_overlap(scores: Path, threshold: float) -> dict:
    row = duckdb.connect().execute(
        """
        SELECT count_if(score >= ?),
               count_if(bot_buy_label = 1),
               count_if(score >= ? AND bot_buy_label = 1),
               count_if(score >= ? AND bot_buy_label = 1)
                 / nullif(count_if(score >= ?), 0),
               count_if(score >= ? AND bot_buy_label = 1)
                 / nullif(count_if(bot_buy_label = 1), 0)
        FROM read_parquet(?)
        """,
        [threshold] * 5 + [str(scores)],
    ).fetchone()
    return dict(
        zip(
            ["replica_entries", "bot_entries", "overlap", "precision", "recall"],
            row,
        )
    )


def run(
    config_path: str | Path,
    model_type: str,
    threshold: float,
    schema: TradeSchema = TradeSchema(),
) -> dict:
    cfg = load_config(config_path)
    root = Path(cfg["data_root"])
    output = Path(cfg["output_root"]) / "backtest" / model_type
    output.mkdir(parents=True, exist_ok=True)
    scores = Path(cfg["output_root"]) / "model" / model_type / "test_scores.parquet"
    frozen = output / "frozen_entries.parquet"
    freeze_entries(scores, threshold, frozen)
    con = connect(cfg["duckdb"])
    results = {"selection_overlap": selection_overlap(scores, threshold), "scenarios": []}
    for scenario in DEFAULT_SCENARIOS:
        path = output / f"trades_delay_{scenario.slot_delay}.parquet"
        simulate(
            con,
            frozen,
            Path(cfg["artifact_root"]) / "labeled_features.parquet",
            root / "pumpfun_trades.parquet",
            schema,
            scenario,
            path,
        )
        results["scenarios"].append(
            {"execution": asdict(scenario), "metrics": summarize(con, path)}
        )
    (output / "metrics.json").write_text(
        json.dumps(results, indent=2), encoding="utf-8"
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument("--model", choices=["lightgbm", "xgboost"], default="lightgbm")
    parser.add_argument("--threshold", type=float, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.config, args.model, args.threshold), indent=2))


if __name__ == "__main__":
    main()
