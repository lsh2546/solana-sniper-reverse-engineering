"""Chronological LightGBM/XGBoost training with bounded-memory scoring."""

from __future__ import annotations

import argparse
import json
import pickle
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    precision_recall_curve,
    precision_recall_fscore_support,
    roc_auc_score,
)

from .config import load_config
from .db import connect, parquet_scan


@dataclass(frozen=True)
class TimeSplit:
    train_end: int = 1781481599  # 2026-06-14 23:59:59 UTC
    validation_end: int = 1782086399  # 2026-06-21 23:59:59 UTC
    test_end: int = 1782863999  # 2026-06-30 23:59:59 UTC


FEATURE_COLUMNS = [
    "deploy_hour",
    "deploy_dow",
    "deploy_hour_sin",
    "deploy_hour_cos",
    "creator_prior_activity_count",
    "creator_prior_deploy_count",
    "creator_interdeploy_s",
    "creator_wallet_age_s",
    "creator_inactive_s",
    "creator_prior_volume_sol",
    "creator_prior_buy_count",
    "creator_prior_sell_count",
    "creator_prior_launch_count",
    "creator_prior_gas_sol",
    "creator_sell_buy_ratio",
    "fee_sol",
    "compute_units",
    "compute_unit_limit",
    "compute_unit_price_micro_lamports",
    "instruction_count",
    "inner_instruction_count",
    "signer_balance_delta_sol",
    "signer_token_amount",
    "outer_system_transfer_sol",
    "name_length",
    "symbol_length",
    "uri_is_ipfs",
    "uri_is_https",
    "jito_bundle_present",
    "jito_landed_tip_sol",
    "jito_landed_cu",
    "jito_block_index",
    "bundle_tx_count",
    "deployer_is_tipper",
]

FORBIDDEN_COLUMNS = {
    "future_price", "future_mcap", "pnl", "pnl_sol", "roi", "hit", "outcome"
}


def assert_feature_contract(columns: set[str]) -> None:
    missing = set(FEATURE_COLUMNS) - columns
    if missing:
        raise ValueError(f"Missing model features: {sorted(missing)}")
    leaked = FORBIDDEN_COLUMNS & columns
    if leaked:
        raise ValueError(f"Forbidden look-ahead columns: {sorted(leaked)}")


def create_labeled_matrix(con, bought: Path, not_bought: Path, output: Path) -> None:
    """Union frozen features without exposing outcome relations."""
    output.parent.mkdir(parents=True, exist_ok=True)
    target = output.resolve().as_posix().replace("'", "''")
    con.execute(
        f"""
        COPY (
          SELECT *, 1::UTINYINT AS bot_buy_label FROM {parquet_scan(bought)}
          UNION ALL BY NAME
          SELECT *, 0::UTINYINT AS bot_buy_label FROM {parquet_scan(not_bought)}
        ) TO '{target}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
        """
    )


def create_training_sample(
    con, matrix: Path, output: Path, split: TimeSplit, negative_keep_rate: float
) -> None:
    """Keep all positives and a deterministic hash sample of train negatives."""
    if not 0 < negative_keep_rate <= 1:
        raise ValueError("negative_keep_rate must be in (0, 1]")
    denominator = 1_000_000
    cutoff = round(negative_keep_rate * denominator)
    target = output.resolve().as_posix().replace("'", "''")
    con.execute(
        f"""
        COPY (
          SELECT *
          FROM {parquet_scan(matrix)}
          WHERE t_decision <= {split.train_end}
            AND (
              bot_buy_label = 1
              OR abs(hash(token_address)) % {denominator} < {cutoff}
            )
        ) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )


def load_xy(path: Path) -> tuple[pd.DataFrame, np.ndarray]:
    projection = ", ".join(FEATURE_COLUMNS + ["bot_buy_label"])
    frame = duckdb.connect().execute(
        f"SELECT {projection} FROM read_parquet(?)", [str(path)]
    ).fetchdf()
    y = frame.pop("bot_buy_label").to_numpy(dtype=np.uint8)
    return frame.replace([np.inf, -np.inf], np.nan), y


def build_estimator(model_type: str, scale_pos_weight: float):
    common = dict(
        n_estimators=700,
        learning_rate=0.035,
        max_depth=8,
        subsample=0.8,
        colsample_bytree=0.85,
        reg_lambda=2.0,
        scale_pos_weight=scale_pos_weight,
        n_jobs=-1,
        random_state=2026,
    )
    if model_type == "lightgbm":
        from lightgbm import LGBMClassifier

        return LGBMClassifier(
            objective="binary",
            num_leaves=31,
            min_child_samples=100,
            importance_type="gain",
            verbosity=-1,
            **common,
        )
    if model_type == "xgboost":
        from xgboost import XGBClassifier

        return XGBClassifier(
            objective="binary:logistic",
            eval_metric="aucpr",
            min_child_weight=20,
            tree_method="hist",
            **common,
        )
    raise ValueError(model_type)


def train_estimator(sample: Path, model_type: str, negative_keep_rate: float):
    x, y = load_xy(sample)
    positives = max(int(y.sum()), 1)
    sampled_negatives = max(len(y) - positives, 1)
    # Estimate the unsampled imbalance rather than optimizing for the sample.
    weight = sampled_negatives / positives / negative_keep_rate
    model = build_estimator(model_type, weight)
    model.fit(x, y)
    return model, len(y)


def score_time_range(
    model, matrix: Path, start_exclusive: int, end_inclusive: int,
    batch_size: int = 100_000
) -> pd.DataFrame:
    """Score projected Parquet batches; source data never enters pandas wholesale."""
    parts: list[pd.DataFrame] = []
    projection = ", ".join(
        ["token_address", "t_decision", "bot_buy_label", *FEATURE_COLUMNS]
    )
    cursor = duckdb.connect().execute(
        f"""
        SELECT {projection}
        FROM read_parquet(?)
        WHERE t_decision > ? AND t_decision <= ?
        ORDER BY t_decision, token_address
        """,
        [str(matrix), start_exclusive, end_inclusive],
    )
    vectors_per_chunk = max(1, batch_size // 2048)
    while True:
        frame = cursor.fetch_df_chunk(vectors_per_chunk)
        if frame.empty:
            break
        probability = model.predict_proba(
            frame[FEATURE_COLUMNS].replace([np.inf, -np.inf], np.nan)
        )[:, 1]
        parts.append(
            pd.DataFrame(
                {
                    "token_address": frame.token_address,
                    "t_decision": frame.t_decision,
                    "bot_buy_label": frame.bot_buy_label,
                    "score": probability,
                }
            )
        )
    if not parts:
        raise RuntimeError("No rows in requested chronological split")
    return pd.concat(parts, ignore_index=True)


def choose_threshold(y: np.ndarray, probability: np.ndarray) -> float:
    precision, recall, thresholds = precision_recall_curve(y, probability)
    if not len(thresholds):
        return 0.5
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(
        precision[:-1] + recall[:-1], 1e-15
    )
    return float(thresholds[int(np.nanargmax(f1))])


def classification_metrics(
    y: np.ndarray, probability: np.ndarray, threshold: float
) -> dict[str, float]:
    predicted = probability >= threshold
    precision, recall, f1, _ = precision_recall_fscore_support(
        y, predicted, average="binary", zero_division=0
    )
    return {
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1),
        "pr_auc": float(average_precision_score(y, probability)),
        "roc_auc": float(roc_auc_score(y, probability)),
        "prevalence": float(np.mean(y)),
        "entries": int(predicted.sum()),
    }


def precision_operating_points(
    y: np.ndarray, probability: np.ndarray, targets=(0.5, 0.8, 0.9)
) -> dict[str, dict[str, float]]:
    precision, recall, thresholds = precision_recall_curve(y, probability)
    result = {}
    for target in targets:
        indices = np.flatnonzero(precision[:-1] >= target)
        if not len(indices):
            result[str(target)] = {"reachable": False}
            continue
        # Among thresholds meeting precision, retain the highest recall.
        index = int(indices[np.argmax(recall[indices])])
        result[str(target)] = {
            "reachable": True,
            "threshold": float(thresholds[index]),
            "precision": float(precision[index]),
            "recall": float(recall[index]),
        }
    return result


def explain(model, sample: Path, output: Path, max_rows: int = 5000) -> None:
    """Persist gain importance, bounded SHAP values, and a summary chart."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import shap

    output.mkdir(parents=True, exist_ok=True)
    x, _ = load_xy(sample)
    x = x.sample(min(max_rows, len(x)), random_state=2026)
    gain = pd.DataFrame(
        {"feature": FEATURE_COLUMNS, "gain_importance": model.feature_importances_}
    ).sort_values("gain_importance", ascending=False)
    gain.to_csv(output / "feature_importance.csv", index=False)
    fig, ax = plt.subplots(figsize=(8, 5))
    top_gain = gain.head(10).sort_values("gain_importance")
    ax.barh(top_gain.feature, top_gain.gain_importance, color="#2D7FF9")
    ax.set_title("Top-10 split-gain feature importance")
    ax.set_xlabel("Gain")
    fig.tight_layout()
    fig.savefig(output / "feature_importance.png", dpi=180, bbox_inches="tight")
    plt.close(fig)
    explainer = shap.TreeExplainer(model)
    values = explainer.shap_values(x)
    if isinstance(values, list):
        values = values[-1]
    values = np.asarray(values)
    np.savez_compressed(
        output / "shap_values.npz",
        values=values,
        data=x.to_numpy(),
        feature_names=np.asarray(FEATURE_COLUMNS),
    )
    pd.DataFrame(
        {"feature": FEATURE_COLUMNS, "mean_abs_shap": np.abs(values).mean(axis=0)}
    ).sort_values("mean_abs_shap", ascending=False).to_csv(
        output / "shap_importance.csv", index=False
    )
    shap.summary_plot(values, x, show=False, max_display=10)
    plt.tight_layout()
    plt.savefig(output / "shap_summary.png", dpi=180, bbox_inches="tight")
    plt.close()


def plot_pr_curves(validation: pd.DataFrame, test: pd.DataFrame, output: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7, 5))
    for label, frame, color in [
        ("validation", validation, "#2D7FF9"),
        ("test", test, "#21C77A"),
    ]:
        precision, recall, _ = precision_recall_curve(
            frame.bot_buy_label, frame.score
        )
        ap = average_precision_score(frame.bot_buy_label, frame.score)
        ax.plot(recall, precision, color=color, label=f"{label} AP={ap:.4f}")
    ax.set_xlabel("Recall")
    ax.set_ylabel("Precision")
    ax.set_title("Positive-class precision–recall")
    ax.grid(alpha=0.2)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(output / "precision_recall_curve.png", dpi=180)
    plt.close(fig)


def run(config_path: str | Path, model_type: str, negative_keep_rate: float) -> dict:
    cfg = load_config(config_path)
    artifact = Path(cfg["artifact_root"])
    output = Path(cfg["output_root"]) / "model" / model_type
    con = connect(cfg["duckdb"])
    matrix = artifact / "labeled_features.parquet"
    if not matrix.exists():
        create_labeled_matrix(
            con,
            artifact / "bought_features.parquet",
            artifact / "not_bought_features.parquet",
            matrix,
        )
    schema = {
        row[0]
        for row in con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)", [str(matrix)]
        ).fetchall()
    }
    assert_feature_contract(schema)
    split = TimeSplit()
    sample = artifact / f"training_sample_{negative_keep_rate:.3f}.parquet"
    create_training_sample(con, matrix, sample, split, negative_keep_rate)
    model, train_rows = train_estimator(sample, model_type, negative_keep_rate)
    validation = score_time_range(
        model, matrix, split.train_end, split.validation_end
    )
    threshold = choose_threshold(
        validation.bot_buy_label.to_numpy(), validation.score.to_numpy()
    )
    test = score_time_range(model, matrix, split.validation_end, split.test_end)
    result = {
        "model_type": model_type,
        "threshold": threshold,
        "negative_keep_rate": negative_keep_rate,
        "train_rows": train_rows,
        "validation_rows": len(validation),
        "test_rows": len(test),
        "validation": classification_metrics(
            validation.bot_buy_label.to_numpy(),
            validation.score.to_numpy(),
            threshold,
        ),
        "validation_precision_operating_points": precision_operating_points(
            validation.bot_buy_label.to_numpy(), validation.score.to_numpy()
        ),
        "test": classification_metrics(
            test.bot_buy_label.to_numpy(), test.score.to_numpy(), threshold
        ),
        "split": asdict(split),
    }
    output.mkdir(parents=True, exist_ok=True)
    validation.to_parquet(output / "validation_scores.parquet", index=False)
    test.to_parquet(output / "test_scores.parquet", index=False)
    with (output / "model.pkl").open("wb") as handle:
        pickle.dump(model, handle)
    explain(model, sample, output)
    plot_pr_curves(validation, test, output)
    (output / "metrics.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument("--model", choices=["lightgbm", "xgboost"], default="lightgbm")
    parser.add_argument("--negative-keep-rate", type=float, default=0.1)
    args = parser.parse_args()
    print(json.dumps(run(args.config, args.model, args.negative_keep_rate), indent=2))


if __name__ == "__main__":
    main()
