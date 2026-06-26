import argparse
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from plot_metrics import (
    cstx_average_series,
    ensure_dir,
    ewma,
    prepare_plot_metrics,
    read_final_metrics,
    read_metrics,
    read_run_config,
)


COLORS = {"Baseline": "#1f77b4", "APR": "#ff7f0e"}


def load_run(run_dir, label, args):
    metrics = read_metrics(run_dir)
    config = read_run_config(run_dir)
    metrics, x_col, _, x_label = prepare_plot_metrics(
        metrics,
        include_drain_epochs=False,
        min_total_tx=args.min_total_tx,
        x_axis=args.x_axis,
        run_config=config,
    )
    if metrics.empty:
        raise ValueError(f"{label} has no workload rows after filtering")
    return {
        "label": label,
        "metrics": metrics,
        "x_col": x_col,
        "x_label": x_label,
        "final": read_final_metrics(run_dir),
    }


def cstx_series(df, span, view):
    if view == "raw":
        return df["u_t"], "raw"
    if view == "both":
        return ewma(df["u_t"], span=span), f"EWMA span={span}"
    series, _ = cstx_average_series(df, span, view)
    labels = {
        "ewma": f"EWMA span={span}",
        "rolling": f"rolling mean window={span}",
        "weighted_rolling": f"traffic-weighted mean window={span}",
        "cumulative": "cumulative mean",
    }
    return series, labels[view]


def plot_cstx(runs, output_dir, span, view):
    plt.figure(figsize=(11, 5.5))
    for run in runs:
        df = run["metrics"]
        series, description = cstx_series(df, span, view)
        plt.plot(
            df[run["x_col"]],
            series,
            label=f"{run['label']} ({description})",
            color=COLORS[run["label"]],
            linewidth=2.5,
        )
    plt.xlabel(runs[0]["x_label"])
    plt.ylabel("CSTX Ratio $u_t$")
    plt.ylim(0, 1.05)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "comparison_cstx_ratio.png"), dpi=300)
    plt.close()


def plot_variance(runs, output_dir, span):
    plt.figure(figsize=(11, 5.5))
    for run in runs:
        df = run["metrics"]
        var_col = "norm_var_t" if "norm_var_t" in df.columns else "v_t"
        plt.plot(
            df[run["x_col"]],
            ewma(df[var_col], span=span),
            label=f"{run['label']} (EWMA span={span})",
            color=COLORS[run["label"]],
            linewidth=2.5,
        )
    plt.xlabel(runs[0]["x_label"])
    plt.ylabel("Normalized Shard-Load Variance")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "comparison_load_variance.png"), dpi=300)
    plt.close()


def plot_distributions(runs, output_dir):
    labels = [run["label"] for run in runs]
    colors = [COLORS[label] for label in labels]

    plt.figure(figsize=(6, 5))
    boxes = plt.boxplot(
        [run["metrics"]["u_t"].dropna() for run in runs],
        tick_labels=labels,
        patch_artist=True,
    )
    for box, color in zip(boxes["boxes"], colors):
        box.set_facecolor(color)
        box.set_alpha(0.65)
    plt.ylabel("CSTX Ratio $u_t$")
    plt.grid(True, axis="y", alpha=0.25)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "comparison_cstx_boxplot.png"), dpi=300)
    plt.close()

    variance = []
    for run in runs:
        df = run["metrics"]
        var_col = "norm_var_t" if "norm_var_t" in df.columns else "v_t"
        variance.append(df[var_col].dropna())
    plt.figure(figsize=(6, 5))
    boxes = plt.boxplot(variance, tick_labels=labels, patch_artist=True)
    for box, color in zip(boxes["boxes"], colors):
        box.set_facecolor(color)
        box.set_alpha(0.65)
    plt.ylabel("Normalized Shard-Load Variance")
    plt.grid(True, axis="y", alpha=0.25)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "comparison_variance_boxplot.png"), dpi=300)
    plt.close()


def plot_final_metric(runs, output_dir, key, ylabel, filename):
    values = [run["final"].get(key, np.nan) for run in runs]
    if not np.isfinite(values).all():
        return
    labels = [run["label"] for run in runs]
    colors = [COLORS[label] for label in labels]
    plt.figure(figsize=(6, 5))
    bars = plt.bar(labels, values, color=colors, width=0.55)
    plt.ylabel(ylabel)
    top = max(values)
    plt.ylim(0, top * 1.18 if top > 0 else 1)
    for bar, value in zip(bars, values):
        plt.text(
            bar.get_x() + bar.get_width() / 2,
            value + top * 0.025,
            f"{value:.3f}",
            ha="center",
        )
    plt.grid(True, axis="y", alpha=0.25)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, filename), dpi=300)
    plt.close()


def plot_migrations(runs, output_dir):
    labels = [run["label"] for run in runs]
    colors = [COLORS[label] for label in labels]
    counts = []
    costs = []
    for run in runs:
        df = run["metrics"]
        counts.append(df["migration_count"].sum() if "migration_count" in df else 0)
        costs.append(df["migration_cost"].sum() if "migration_cost" in df else 0)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.8))
    bars = axes[0].bar(labels, counts, color=colors, width=0.55)
    axes[0].set_ylabel("Total Migration Count")
    axes[0].grid(True, axis="y", alpha=0.25)
    axes[0].bar_label(bars, fmt="%.0f", padding=3)

    bars = axes[1].bar(labels, costs, color=colors, width=0.55)
    axes[1].set_ylabel("Cumulative Migration Cost")
    axes[1].grid(True, axis="y", alpha=0.25)
    axes[1].bar_label(bars, fmt="%.3f", padding=3)
    fig.tight_layout()
    fig.savefig(os.path.join(output_dir, "comparison_migrations.png"), dpi=300)
    plt.close(fig)


def write_summary(runs, output_dir):
    rows = []
    for run in runs:
        df = run["metrics"]
        total_tx = df["total_tx"].sum() if "total_tx" in df else len(df)
        weighted_cstx = (
            (df["u_t"] * df["total_tx"]).sum() / total_tx
            if "total_tx" in df and total_tx > 0
            else df["u_t"].mean()
        )
        var_col = "norm_var_t" if "norm_var_t" in df.columns else "v_t"
        rows.append(
            {
                "mode": run["label"],
                "workload_epochs": len(df),
                "mean_cstx": df["u_t"].mean(),
                "median_cstx": df["u_t"].median(),
                "weighted_cstx": weighted_cstx,
                "mean_normalized_variance": df[var_col].mean(),
                "mean_epoch_tps": df["tps_t"].mean() if "tps_t" in df else np.nan,
                "migration_count": df["migration_count"].sum()
                if "migration_count" in df
                else np.nan,
                "cumulative_migration_cost": df["migration_cost"].sum()
                if "migration_cost" in df
                else np.nan,
                "final_tps": run["final"].get("tps", np.nan),
                "final_latency": run["final"].get("latency", np.nan),
                "final_cross_ratio": run["final"].get("cross_ratio", np.nan),
            }
        )
    pd.DataFrame(rows).to_csv(
        os.path.join(output_dir, "comparison_summary.csv"), index=False
    )


def main():
    parser = argparse.ArgumentParser(
        description="Create side-by-side figures for one baseline and one APR run."
    )
    parser.add_argument("--baseline_dir", required=True)
    parser.add_argument("--apr_dir", required=True)
    parser.add_argument(
        "--figures_dir", default="results/comparison/baseline-vs-apr"
    )
    parser.add_argument("--span", type=int, default=20)
    parser.add_argument("--min_total_tx", type=float, default=500.0)
    parser.add_argument(
        "--cstx_view",
        choices=["raw", "both", "ewma", "rolling", "weighted_rolling", "cumulative"],
        default="weighted_rolling",
    )
    parser.add_argument(
        "--x_axis",
        choices=["active_epoch", "aero_epoch", "block_count", "workload_block_count"],
        default="workload_block_count",
    )
    args = parser.parse_args()

    ensure_dir(args.figures_dir)
    runs = [
        load_run(args.baseline_dir, "Baseline", args),
        load_run(args.apr_dir, "APR", args),
    ]

    if runs[0]["x_label"] != runs[1]["x_label"]:
        raise ValueError("runs produced incompatible x-axis labels")

    plot_cstx(runs, args.figures_dir, args.span, args.cstx_view)
    plot_variance(runs, args.figures_dir, args.span)
    plot_distributions(runs, args.figures_dir)
    plot_final_metric(
        runs, args.figures_dir, "tps", "Average TPS", "comparison_final_tps.png"
    )
    plot_final_metric(
        runs,
        args.figures_dir,
        "latency",
        "Average Latency",
        "comparison_final_latency.png",
    )
    plot_final_metric(
        runs,
        args.figures_dir,
        "cross_ratio",
        "Final Cross-Shard Ratio",
        "comparison_final_cross_ratio.png",
    )
    plot_migrations(runs, args.figures_dir)
    write_summary(runs, args.figures_dir)
    print(f"Saved comparison figures to: {os.path.abspath(args.figures_dir)}")


if __name__ == "__main__":
    main()
