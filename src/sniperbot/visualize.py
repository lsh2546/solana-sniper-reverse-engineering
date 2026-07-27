"""Competition media-gallery charts from compact pipeline artifacts."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from .config import load_config


COLORS = {
    "navy": "#081A33",
    "blue": "#2D7FF9",
    "cyan": "#26C6DA",
    "green": "#21C77A",
    "red": "#F25F5C",
    "gray": "#91A4BA",
}


def _style() -> None:
    plt.rcParams.update(
        {
            "figure.facecolor": "white",
            "axes.facecolor": "#F7F9FC",
            "axes.edgecolor": "#D7DFEA",
            "axes.titleweight": "bold",
            "axes.titlesize": 13,
            "font.size": 10,
            "grid.alpha": 0.2,
        }
    )


def clipped(series: pd.Series, low: float = 0.01, high: float = 0.99) -> pd.Series:
    return series.clip(series.quantile(low), series.quantile(high))


def render(config_path: str | Path) -> list[Path]:
    cfg = load_config(config_path)
    artifact = Path(cfg["artifact_root"])
    media = Path(cfg["output_root"]) / "media"
    media.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    ledger = con.execute(
        """
        SELECT * FROM read_parquet(?)
        ORDER BY first_buy_time, token_address
        """,
        [str(artifact / "part1_token_ledger.parquet")],
    ).fetchdf()
    latency = con.execute(
        "SELECT * FROM read_parquet(?)",
        [str(artifact / "part1_latency.parquet")],
    ).fetchdf()
    _style()
    outputs: list[Path] = []

    plots = [
        (
            clipped(ledger.gross_entry_sol, 0, 0.99),
            "Entry size (SOL, clipped at p99)",
            COLORS["blue"],
            "entry_size_distribution.png",
        ),
        (
            clipped(ledger.hold_seconds, 0, 0.99),
            "Observed hold time (seconds, clipped at p99)",
            COLORS["cyan"],
            "hold_time_distribution.png",
        ),
        (
            clipped(ledger.pnl_sol),
            "Observed P&L (SOL, clipped p1–p99)",
            COLORS["green"],
            "pnl_distribution.png",
        ),
        (
            clipped(latency.latency_seconds, 0, 0.99),
            "Deployment-to-buy latency (seconds, clipped at p99)",
            COLORS["gray"],
            "latency_distribution.png",
        ),
    ]
    for values, title, color, filename in plots:
        fig, ax = plt.subplots(figsize=(8, 4.5))
        ax.hist(values.dropna(), bins=60, color=color, alpha=0.9)
        ax.axvline(values.median(), color=COLORS["navy"], linestyle="--", label="median")
        ax.set_title(title)
        ax.set_ylabel("Tokens")
        ax.grid(axis="y")
        ax.legend(frameon=False)
        path = media / filename
        fig.tight_layout()
        fig.savefig(path, dpi=180)
        plt.close(fig)
        outputs.append(path)

    equity = ledger[["first_buy_time", "pnl_sol"]].dropna().copy()
    equity["equity_sol"] = equity.pnl_sol.cumsum()
    equity["peak"] = equity.equity_sol.cummax()
    equity["drawdown_sol"] = equity["peak"] - equity.equity_sol
    fig, (top, bottom) = plt.subplots(
        2, 1, figsize=(9, 6), sharex=True, gridspec_kw={"height_ratios": [2, 1]}
    )
    top.plot(equity.first_buy_time, equity.equity_sol, color=COLORS["blue"], lw=1.5)
    top.set_title("Target wallet observed equity curve")
    top.set_ylabel("Cumulative SOL")
    top.grid()
    bottom.fill_between(
        equity.first_buy_time, equity.drawdown_sol, color=COLORS["red"], alpha=0.7
    )
    bottom.set_ylabel("Drawdown")
    bottom.grid()
    path = media / "equity_drawdown.png"
    fig.tight_layout()
    fig.savefig(path, dpi=180)
    plt.close(fig)
    outputs.append(path)

    fig, axes = plt.subplots(2, 2, figsize=(12, 7))
    fig.suptitle(
        "ZERO-BLOCK DNA · Solana Sniper Reverse Engineering",
        fontsize=20,
        fontweight="bold",
        color=COLORS["navy"],
    )
    cover_data = [
        (clipped(ledger.gross_entry_sol, 0, 0.99), "Entry SOL", COLORS["blue"]),
        (clipped(latency.latency_seconds, 0, 0.99), "Latency seconds", COLORS["gray"]),
        (clipped(ledger.hold_seconds, 0, 0.99), "Hold seconds", COLORS["cyan"]),
        (clipped(ledger.pnl_sol), "Observed P&L SOL", COLORS["green"]),
    ]
    for ax, (values, title, color) in zip(axes.flat, cover_data):
        ax.hist(values.dropna(), bins=45, color=color)
        ax.set_title(title)
        ax.grid(axis="y")
    fig.text(
        0.5,
        0.01,
        "Strict t_decision cutoff · DuckDB streaming · LightGBM/XGBoost + SHAP",
        ha="center",
        color=COLORS["navy"],
    )
    path = media / "cover.png"
    fig.tight_layout(rect=(0, 0.035, 1, 0.94))
    fig.savefig(path, dpi=180)
    plt.close(fig)
    outputs.append(path)
    return outputs


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/local.yaml")
    args = parser.parse_args()
    for path in render(args.config):
        print(path)


if __name__ == "__main__":
    main()

