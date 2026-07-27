from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import load_config
from .db import connect, parquet_scan


TOKEN_LEDGER_SQL = """
COPY (
    WITH typed AS (
        SELECT
            token_address,
            token_symbol,
            tx_hash,
            timestamp,
            to_timestamp(timestamp) AS event_time,
            event_type,
            is_open_or_close,
            try_cast(token_amount AS DOUBLE) AS token_amount,
            try_cast(quote_amount AS DOUBLE) AS quote_amount_sol,
            try_cast(cost_usd AS DOUBLE) AS cost_usd,
            try_cast(gas_native AS DOUBLE) AS gas_sol,
            try_cast(priority_fee AS DOUBLE) AS priority_fee_sol,
            try_cast(tip_fee AS DOUBLE) AS tip_fee_sol
        FROM {activity_scan}
        WHERE token_address IS NOT NULL AND token_address <> ''
    ),
    per_token AS (
        SELECT
            token_address,
            any_value(token_symbol) AS token_symbol,
            min(event_time) FILTER (event_type = 'buy') AS first_buy_time,
            max(event_time) FILTER (event_type = 'sell') AS last_sell_time,
            count(*) FILTER (event_type = 'buy') AS buy_count,
            count(*) FILTER (event_type = 'sell') AS sell_count,
            count(*) FILTER (event_type = 'burn') AS burn_count,
            sum(quote_amount_sol) FILTER (event_type = 'buy') AS gross_entry_sol,
            sum(quote_amount_sol) FILTER (event_type = 'sell') AS gross_exit_sol,
            -- gas_native already contains base + priority + tip in this source.
            -- Keep components for diagnostics but charge the inclusive value once.
            sum(coalesce(gas_sol, 0)) AS explicit_fees_sol,
            sum(coalesce(priority_fee_sol, 0)) AS priority_fees_sol,
            sum(coalesce(tip_fee_sol, 0)) AS tip_fees_sol,
            sum(token_amount) FILTER (event_type = 'buy') AS tokens_bought,
            sum(token_amount) FILTER (event_type = 'sell') AS tokens_sold,
            bool_or(is_open_or_close = 1 AND event_type = 'buy') AS observed_open,
            bool_or(is_open_or_close = 1 AND event_type = 'sell') AS observed_close
        FROM typed
        GROUP BY token_address
    )
    SELECT
        *,
        epoch(last_sell_time - first_buy_time) AS hold_seconds,
        gross_exit_sol - gross_entry_sol - explicit_fees_sol AS pnl_sol,
        CASE WHEN gross_entry_sol > 0
             THEN (gross_exit_sol - gross_entry_sol - explicit_fees_sol)
                  / gross_entry_sol END AS roi,
        sell_count > 1 AS partial_or_multi_exit
    FROM per_token
    WHERE buy_count > 0
) TO '{ledger_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
"""


SUMMARY_SQL = """
SELECT
    count(*) AS tokens_bought,
    avg(gross_entry_sol) AS mean_entry_sol,
    median(gross_entry_sol) AS median_entry_sol,
    stddev_samp(gross_entry_sol) AS std_entry_sol,
    avg(hold_seconds) AS mean_hold_seconds,
    median(hold_seconds) AS median_hold_seconds,
    avg((pnl_sol > 0)::INT) AS hit_rate,
    avg(pnl_sol) FILTER (pnl_sol > 0) AS avg_win_sol,
    avg(pnl_sol) FILTER (pnl_sol <= 0) AS avg_loss_sol,
    sum(pnl_sol) AS total_pnl_sol,
    max(sell_count) AS max_sell_count,
    avg(partial_or_multi_exit::INT) AS multi_exit_share,
    sum(burn_count) AS burn_events
FROM read_parquet(?)
"""

LATENCY_SQL = """
COPY (
    WITH first_buys AS (
        SELECT
            a.token_address,
            min_by(a.tx_hash, a.timestamp) AS buy_tx_hash,
            min(a.timestamp) AS buy_time
        FROM {activity_scan} a
        WHERE a.event_type = 'buy'
        GROUP BY a.token_address
    )
    SELECT
        d.token_address,
        d.blockTime AS deploy_time,
        d.blockSlot AS deploy_slot,
        w.blockTime AS buy_time,
        w.blockSlot AS buy_slot,
        w.blockTime - d.blockTime AS latency_seconds,
        w.blockSlot - d.blockSlot AS latency_slots,
        w.blockSlot = d.blockSlot AS zero_block
    FROM first_buys b
    JOIN {deploy_scan} d USING (token_address)
    JOIN {wallet_index_scan} w ON w.tx_hash = b.buy_tx_hash
) TO '{latency_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
"""

INBLOCK_SQL = """
COPY (
    WITH bot_buys AS (
        SELECT
            token_address,
            min_by(block_slot, (block_slot, tx_index, event_index)) AS buy_slot,
            min_by(tx_index, (block_slot, tx_index, event_index)) AS buy_tx_index,
            min_by(tx_hash, (block_slot, tx_index, event_index)) AS buy_tx_hash
        FROM {trade_scan}
        WHERE user_address = '{target_wallet}' AND lower(side) = 'buy'
        GROUP BY token_address
    )
    SELECT
        d.token_address,
        d.blockSlot AS deploy_slot,
        t.buy_slot,
        x.transaction_index AS deploy_tx_index,
        t.buy_tx_index,
        t.buy_tx_hash,
        t.buy_slot - d.blockSlot AS latency_slots,
        CASE
          WHEN t.buy_slot <> d.blockSlot THEN 'later_slot'
          WHEN t.buy_tx_index = x.transaction_index THEN 'same_tx'
          WHEN t.buy_tx_index = x.transaction_index + 1 THEN 'next_tx'
          WHEN t.buy_tx_index > x.transaction_index + 1 THEN 'later_tx'
          ELSE 'before_or_unknown'
        END AS inblock_position
    FROM {deploy_scan} d
    JOIN bot_buys t USING (token_address)
    LEFT JOIN {deploy_tx_scan} x USING (token_address)
) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
"""


def run(config_path: str | Path) -> dict:
    cfg = load_config(config_path)
    data_root = Path(cfg["data_root"])
    artifact_root = Path(cfg["artifact_root"])
    output_root = Path(cfg["output_root"])
    artifact_root.mkdir(parents=True, exist_ok=True)
    output_root.mkdir(parents=True, exist_ok=True)

    activity = data_root / "5brv79e_activity.parquet"
    if not activity.exists():
        raise FileNotFoundError(activity)

    ledger = artifact_root / "part1_token_ledger.parquet"
    con = connect(cfg["duckdb"])
    sql = TOKEN_LEDGER_SQL.format(
        activity_scan=parquet_scan(activity),
        ledger_path=ledger.resolve().as_posix().replace("'", "''"),
    )
    con.execute(sql)
    columns = [item[0] for item in con.execute(SUMMARY_SQL, [str(ledger)]).description]
    values = con.fetchone()
    summary = dict(zip(columns, values))
    deploy_index = data_root / "bought_deploy_txs_index.parquet"
    wallet_index = data_root / "5brv79e_activity_txs_index.parquet"
    if deploy_index.exists() and wallet_index.exists():
        latency = artifact_root / "part1_latency.parquet"
        con.execute(
            LATENCY_SQL.format(
                activity_scan=parquet_scan(activity),
                deploy_scan=parquet_scan(deploy_index),
                wallet_index_scan=parquet_scan(wallet_index),
                latency_path=latency.resolve().as_posix().replace("'", "''"),
            )
        )
        latency_values = con.execute(
            """
            SELECT count(*) matched_tokens,
                   avg(latency_seconds) mean_latency_seconds,
                   median(latency_seconds) median_latency_seconds,
                   avg(latency_slots) mean_latency_slots,
                   median(latency_slots) median_latency_slots,
                   avg(zero_block::INT) zero_block_share
            FROM read_parquet(?)
            """,
            [str(latency)],
        ).fetchone()
        latency_names = [item[0] for item in con.description]
        summary.update(dict(zip(latency_names, latency_values)))
    trades = data_root / "pumpfun_trades.parquet"
    deploy_tx_features = artifact_root / "bought_deploy_tx_features.parquet"
    if trades.exists() and deploy_index.exists() and deploy_tx_features.exists():
        inblock = artifact_root / "part1_inblock_position.parquet"
        con.execute(
            INBLOCK_SQL.format(
                trade_scan=parquet_scan(trades),
                target_wallet=cfg["target_wallet"].replace("'", "''"),
                deploy_scan=parquet_scan(deploy_index),
                deploy_tx_scan=parquet_scan(deploy_tx_features),
                output_path=inblock.resolve().as_posix().replace("'", "''"),
            )
        )
        for position, count in con.execute(
            """
            SELECT inblock_position, count(*)
            FROM read_parquet(?) GROUP BY inblock_position
            """,
            [str(inblock)],
        ).fetchall():
            summary[f"inblock_{position}"] = count
    summary["limitations"] = [
        "In-block transaction position and same-bundle status require June blocks/Jito data.",
        "P&L uses observed wallet cash flows and inclusive gas_native once per event.",
    ]
    with (output_root / "part1_summary.json").open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/local.yaml")
    args = parser.parse_args()
    print(json.dumps(run(args.config), indent=2, default=str))


if __name__ == "__main__":
    main()
