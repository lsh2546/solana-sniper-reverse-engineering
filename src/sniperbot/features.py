from __future__ import annotations

import argparse
from pathlib import Path

from .config import load_config
from .db import connect, parquet_scan


PREFIX_SQL = """
COPY (
    WITH typed AS (
        SELECT
            wallet,
            timestamp AS event_time,
            tx_hash,
            event_type,
            try_cast(quote_amount AS DOUBLE) AS quote_amount_sol,
            try_cast(gas_native AS DOUBLE) AS gas_sol
        FROM {activity_scan}
        WHERE wallet IS NOT NULL AND wallet <> ''
    )
    SELECT
        wallet,
        event_time,
        tx_hash,
        count(*) OVER history AS prior_activity_count,
        min(event_time) OVER history AS first_activity_time,
        sum(coalesce(quote_amount_sol, 0)) OVER history AS prior_volume_sol,
        sum((event_type = 'buy')::INT) OVER history AS prior_buy_count,
        sum((event_type = 'sell')::INT) OVER history AS prior_sell_count,
        sum((event_type = 'launch')::INT) OVER history AS prior_launch_count,
        sum(coalesce(gas_sol, 0)) OVER history AS prior_gas_sol
    FROM typed
    WINDOW history AS (
        PARTITION BY wallet
        ORDER BY event_time, tx_hash
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
) TO '{prefix_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
"""

COMBINED_PREFIX_SQL = """
COPY (
    WITH negative_wallets AS (
        SELECT DISTINCT wallet
        FROM {negative_activity_scan}
        WHERE wallet IS NOT NULL AND wallet <> ''
    ),
    canonical AS (
        -- The negative activity table already contains the complete history for
        -- its wallets.  Give it precedence and only add positive-only wallets;
        -- this avoids a 182M-row hash GROUP BY while preserving de-duplication.
        SELECT wallet, timestamp AS event_time, tx_hash, event_type,
               try_cast(quote_amount AS DOUBLE) AS quote_amount_sol,
               try_cast(gas_native AS DOUBLE) AS gas_sol
        FROM {negative_activity_scan}
        WHERE wallet IS NOT NULL AND wallet <> ''
        UNION ALL
        SELECT wallet, timestamp AS event_time, tx_hash, event_type,
               try_cast(quote_amount AS DOUBLE) AS quote_amount_sol,
               try_cast(gas_native AS DOUBLE) AS gas_sol
        FROM {bought_activity_scan}
        ANTI JOIN negative_wallets USING (wallet)
        WHERE wallet IS NOT NULL AND wallet <> ''
    )
    SELECT
        wallet,
        event_time,
        tx_hash,
        count(*) OVER history AS prior_activity_count,
        min(event_time) OVER history AS first_activity_time,
        sum(coalesce(quote_amount_sol, 0)) OVER history AS prior_volume_sol,
        sum((event_type = 'buy')::INT) OVER history AS prior_buy_count,
        sum((event_type = 'sell')::INT) OVER history AS prior_sell_count,
        sum((event_type = 'launch')::INT) OVER history AS prior_launch_count,
        sum(coalesce(gas_sol, 0)) OVER history AS prior_gas_sol
    FROM canonical
    WINDOW history AS (
        PARTITION BY wallet
        ORDER BY event_time, tx_hash
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
) TO '{prefix_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
"""


FEATURE_SQL = """
COPY (
    WITH deployments AS (
        SELECT
            token_address,
            tx_hash AS deploy_tx_hash,
            coalesce(creator_address, tx_signer) AS deployer,
            blockTime AS t_decision,
            blockSlot AS decision_slot,
            extract(hour FROM to_timestamp(blockTime)) AS deploy_hour,
            extract(dow FROM to_timestamp(blockTime)) AS deploy_dow,
            sin(2 * pi() * extract(hour FROM to_timestamp(blockTime)) / 24.0)
                AS deploy_hour_sin,
            cos(2 * pi() * extract(hour FROM to_timestamp(blockTime)) / 24.0)
                AS deploy_hour_cos
        FROM {deploy_scan}
    ),
    joined AS (
        SELECT
            d.*,
            p.event_time AS max_source_time,
            coalesce(p.prior_activity_count, 0) AS creator_prior_activity_count,
            d.t_decision - p.first_activity_time AS creator_wallet_age_s,
            d.t_decision - p.event_time AS creator_inactive_s,
            coalesce(p.prior_volume_sol, 0) AS creator_prior_volume_sol,
            coalesce(p.prior_buy_count, 0) AS creator_prior_buy_count,
            coalesce(p.prior_sell_count, 0) AS creator_prior_sell_count,
            coalesce(p.prior_launch_count, 0) AS creator_prior_launch_count,
            coalesce(p.prior_gas_sol, 0) AS creator_prior_gas_sol
        FROM deployments d
        ASOF LEFT JOIN {prefix_scan} p
          ON d.deployer = p.wallet
         AND d.t_decision > p.event_time
    )
    SELECT
        *,
        creator_prior_sell_count
            / nullif(creator_prior_buy_count, 0) AS creator_sell_buy_ratio,
        max_source_time IS NULL OR max_source_time < t_decision
            AS temporal_cutoff_valid
    FROM joined
) TO '{feature_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
"""

FULL_FEATURE_SQL = """
COPY (
    WITH deployments_raw AS (
        SELECT *, 1::UTINYINT AS bot_buy_label FROM {bought_deploy_scan}
        UNION ALL BY NAME
        SELECT *, 0::UTINYINT AS bot_buy_label FROM {negative_deploy_scan}
    ),
    deployments AS (
        SELECT
            token_address,
            tx_hash AS deploy_tx_hash,
            coalesce(creator_address, tx_signer) AS deployer,
            blockTime AS t_decision,
            blockSlot AS decision_slot,
            bot_buy_label,
            row_number() OVER (
              PARTITION BY coalesce(creator_address, tx_signer)
              ORDER BY blockTime, blockSlot, tx_hash
            ) - 1 AS creator_prior_deploy_count,
            blockTime - lag(blockTime) OVER (
              PARTITION BY coalesce(creator_address, tx_signer)
              ORDER BY blockTime, blockSlot, tx_hash
            ) AS creator_interdeploy_s
        FROM deployments_raw
        QUALIFY row_number() OVER (
          PARTITION BY token_address ORDER BY bot_buy_label DESC
        ) = 1
    ),
    joined AS (
        SELECT
            d.*,
            extract(hour FROM to_timestamp(d.t_decision)) AS deploy_hour,
            extract(dow FROM to_timestamp(d.t_decision)) AS deploy_dow,
            sin(2*pi()*extract(hour FROM to_timestamp(d.t_decision))/24.0)
              AS deploy_hour_sin,
            cos(2*pi()*extract(hour FROM to_timestamp(d.t_decision))/24.0)
              AS deploy_hour_cos,
            p.event_time AS max_source_time,
            coalesce(p.prior_activity_count, 0) AS creator_prior_activity_count,
            d.t_decision - p.first_activity_time AS creator_wallet_age_s,
            d.t_decision - p.event_time AS creator_inactive_s,
            coalesce(p.prior_volume_sol, 0) AS creator_prior_volume_sol,
            coalesce(p.prior_buy_count, 0) AS creator_prior_buy_count,
            coalesce(p.prior_sell_count, 0) AS creator_prior_sell_count,
            coalesce(p.prior_launch_count, 0) AS creator_prior_launch_count,
            coalesce(p.prior_gas_sol, 0) AS creator_prior_gas_sol,
            x.fee_sol,
            x.compute_units,
            x.compute_unit_limit,
            x.compute_unit_price_micro_lamports,
            x.instruction_count,
            x.inner_instruction_count,
            x.signer_balance_delta_sol,
            x.signer_token_amount,
            x.outer_system_transfer_sol,
            x.name_length,
            x.symbol_length,
            x.uri_is_ipfs,
            x.uri_is_https
        FROM deployments d
        ASOF LEFT JOIN {prefix_scan} p
          ON d.deployer = p.wallet AND d.t_decision > p.event_time
        LEFT JOIN {tx_feature_scan} x USING (token_address)
    )
    SELECT *,
           creator_prior_sell_count
             / nullif(creator_prior_buy_count, 0) AS creator_sell_buy_ratio,
           max_source_time IS NULL OR max_source_time < t_decision
             AS temporal_cutoff_valid,
           false AS jito_bundle_present,
           NULL::DOUBLE AS jito_landed_tip_sol,
           NULL::BIGINT AS jito_landed_cu,
           NULL::INTEGER AS jito_block_index,
           NULL::BIGINT AS bundle_tx_count,
           false AS deployer_is_tipper
    FROM joined
) TO '{feature_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
"""


def build_class_features(
    con,
    deploy_index: Path,
    deployer_activity: Path,
    output_dir: Path,
    class_name: str,
) -> Path:
    """Build exact pre-decision features without materializing source tables."""
    output_dir.mkdir(parents=True, exist_ok=True)
    prefix = output_dir / f"{class_name}_creator_prefix.parquet"
    features = output_dir / f"{class_name}_features.parquet"
    con.execute(
        PREFIX_SQL.format(
            activity_scan=parquet_scan(deployer_activity),
            prefix_path=prefix.resolve().as_posix().replace("'", "''"),
        )
    )
    con.execute(
        FEATURE_SQL.format(
            deploy_scan=parquet_scan(deploy_index),
            prefix_scan=parquet_scan(prefix),
            feature_path=features.resolve().as_posix().replace("'", "''"),
        )
    )
    invalid = con.execute(
        "SELECT count(*) FROM read_parquet(?) WHERE NOT temporal_cutoff_valid",
        [str(features)],
    ).fetchone()[0]
    if invalid:
        raise RuntimeError(f"Temporal cutoff failed for {invalid} rows")
    return features


def build_full_features(con, data_root: Path, output_dir: Path) -> Path:
    """Build the canonical cross-class timeline and exact feature matrix."""
    required = {
        "bought_deploy_txs_index.parquet": data_root / "bought_deploy_txs_index.parquet",
        "not_bought_deploy_txs_index.parquet": data_root
        / "not_bought_deploy_txs_index.parquet",
        "bought_deployers_activity.parquet": data_root
        / "bought_deployers_activity.parquet",
        "not_bought_deployers_activity.parquet": data_root
        / "not_bought_deployers_activity.parquet",
        "bought_deploy_tx_features.parquet": output_dir
        / "bought_deploy_tx_features.parquet",
        "not_bought_deploy_tx_features.parquet": output_dir
        / "not_bought_deploy_tx_features.parquet",
    }
    missing = [name for name, path in required.items() if not path.exists()]
    if missing:
        raise FileNotFoundError(f"Missing full-feature inputs: {missing}")
    output_dir.mkdir(parents=True, exist_ok=True)
    prefix = output_dir / "canonical_creator_prefix.parquet"
    con.execute(
        COMBINED_PREFIX_SQL.format(
            bought_activity_scan=parquet_scan(
                required["bought_deployers_activity.parquet"]
            ),
            negative_activity_scan=parquet_scan(
                required["not_bought_deployers_activity.parquet"]
            ),
            prefix_path=prefix.resolve().as_posix().replace("'", "''"),
        )
    )
    tx_features = output_dir / "all_deploy_tx_features.parquet"
    tx_target = tx_features.resolve().as_posix().replace("'", "''")
    con.execute(
        f"""
        COPY (
          SELECT * EXCLUDE(source_priority)
          FROM (
            SELECT *, 1 AS source_priority
            FROM {parquet_scan(required['bought_deploy_tx_features.parquet'])}
            UNION ALL BY NAME
            SELECT *, 0 AS source_priority
            FROM {parquet_scan(required['not_bought_deploy_tx_features.parquet'])}
          )
          QUALIFY row_number() OVER (
            PARTITION BY token_address ORDER BY source_priority DESC
          ) = 1
        ) TO '{tx_target}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )
    features = output_dir / "labeled_features.parquet"
    con.execute(
        FULL_FEATURE_SQL.format(
            bought_deploy_scan=parquet_scan(
                required["bought_deploy_txs_index.parquet"]
            ),
            negative_deploy_scan=parquet_scan(
                required["not_bought_deploy_txs_index.parquet"]
            ),
            prefix_scan=parquet_scan(prefix),
            tx_feature_scan=parquet_scan(tx_features),
            feature_path=features.resolve().as_posix().replace("'", "''"),
        )
    )
    invalid = con.execute(
        "SELECT count(*) FROM read_parquet(?) WHERE NOT temporal_cutoff_valid",
        [str(features)],
    ).fetchone()[0]
    if invalid:
        raise RuntimeError(f"Temporal cutoff failed for {invalid} rows")
    jito_inputs = [
        data_root / "jito_bundles.parquet",
        data_root / "jito_bundle_transactions.parquet",
        data_root / "jito_bundle_tippers.parquet",
    ]
    if all(path.exists() for path in jito_inputs):
        enriched = output_dir / "labeled_features_jito.parquet"
        target = enriched.resolve().as_posix().replace("'", "''")
        con.execute(
            f"""
            COPY (
              WITH bundle_sizes AS (
                SELECT bundle_id, slot, count(*) AS bundle_tx_count
                FROM {parquet_scan(jito_inputs[1])}
                GROUP BY bundle_id, slot
              ),
              deploy_bundle AS (
                SELECT
                  d.token_address,
                  true AS jito_bundle_present,
                  b.landed_tip_lamports / 1e9 AS jito_landed_tip_sol,
                  b.landed_cu AS jito_landed_cu,
                  b.block_index AS jito_block_index,
                  s.bundle_tx_count,
                  bool_or(tip.tipper_address = d.deployer) AS deployer_is_tipper
                FROM {parquet_scan(features)} d
                JOIN {parquet_scan(jito_inputs[1])} map
                  ON map.tx_signature = d.deploy_tx_hash
                 AND map.slot = d.decision_slot
                JOIN {parquet_scan(jito_inputs[0])} b
                  USING (bundle_id, slot)
                LEFT JOIN bundle_sizes s USING (bundle_id, slot)
                LEFT JOIN {parquet_scan(jito_inputs[2])} tip
                  USING (bundle_id, slot)
                GROUP BY d.token_address, b.landed_tip_lamports,
                         b.landed_cu, b.block_index, s.bundle_tx_count
              )
              SELECT
                f.* EXCLUDE (
                  jito_bundle_present, jito_landed_tip_sol, jito_landed_cu,
                  jito_block_index, bundle_tx_count, deployer_is_tipper
                ),
                coalesce(j.jito_bundle_present, false) AS jito_bundle_present,
                j.jito_landed_tip_sol,
                j.jito_landed_cu,
                j.jito_block_index,
                j.bundle_tx_count,
                coalesce(j.deployer_is_tipper, false) AS deployer_is_tipper
              FROM {parquet_scan(features)} f
              LEFT JOIN deploy_bundle j USING (token_address)
            ) TO '{target}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
            """
        )
        return enriched
    return features


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument(
        "--class-name", choices=["bought", "not_bought", "full"], required=True
    )
    args = parser.parse_args()
    cfg = load_config(args.config)
    root = Path(cfg["data_root"])
    if args.class_name == "full":
        result = build_full_features(
            connect(cfg["duckdb"]), root, Path(cfg["artifact_root"])
        )
        print(result)
        return
    stem = args.class_name
    deploy_index = root / f"{stem}_deploy_txs_index.parquet"
    activity = root / f"{stem}_deployers_activity.parquet"
    for path in (deploy_index, activity):
        if not path.exists():
            raise FileNotFoundError(path)
    con = connect(cfg["duckdb"])
    result = build_class_features(
        con, deploy_index, activity, Path(cfg["artifact_root"]), stem
    )
    print(result)


if __name__ == "__main__":
    main()
