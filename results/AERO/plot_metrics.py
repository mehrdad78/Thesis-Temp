import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


def ensure_dir(path):
    os.makedirs(path, exist_ok=True)


def latest_run(root):
    runs = sorted(glob.glob(os.path.join(root, "run-*")), key=os.path.getmtime)
    return runs[-1] if runs else root


def read_metrics(run_dir):
    path = os.path.join(run_dir, "metrics.csv")
    if not os.path.exists(path):
        raise FileNotFoundError(f"missing metrics.csv in {run_dir}")
    df = pd.read_csv(path)
    if "epoch" not in df.columns:
        df = pd.read_csv(path, header=None)
        if len(df.columns) == 3:
            df.columns = ["epoch", "u_t", "v_t"]
        elif len(df.columns) >= 4:
            names = ["epoch", "u_t", "v_t", "tps_t"]
            df.columns = names + [f"extra_{i}" for i in range(len(df.columns) - len(names))]
    required = {"epoch", "u_t"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"metrics.csv is missing columns: {sorted(missing)}")
    for col in df.columns:
        if col == "phase":
            df[col] = df[col].astype(str).str.lower().str.strip()
        else:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["epoch", "u_t"]).sort_values("epoch")
    duplicated = df["epoch"].duplicated(keep=False)
    if duplicated.any():
        bad = sorted(df.loc[duplicated, "epoch"].astype(int).unique().tolist())
        raise ValueError(f"duplicate epochs detected in one run: {bad[:10]}")
    if not df["u_t"].between(0, 1).all():
        raise ValueError("u_t contains values outside [0, 1]")
    if "norm_var_t" in df.columns and not np.isfinite(df["norm_var_t"]).all():
        raise ValueError("norm_var_t contains non-finite values")
    return df


def read_tx_matrix(run_dir):
    path = os.path.join(run_dir, "tx_matrix_epoch.csv")
    if not os.path.exists(path):
        return None
    df = pd.read_csv(path)
    if "epoch" not in df.columns:
        df = pd.read_csv(path, header=None, names=["epoch", "src", "dst", "count"])
    if df.empty:
        return None
    for col in ("epoch", "src", "dst", "count"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df.dropna()


def read_final_metrics(run_dir):
    path = os.path.join(run_dir, "final_metrics.csv")
    if not os.path.exists(path):
        return {}
    out = {}
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            parts = [p.strip() for p in line.strip().split(",")]
            if not parts:
                continue
            if parts[0] == "final_metrics" and len(parts) >= 4:
                out["tps"] = float(parts[1])
                out["latency"] = float(parts[2])
                out["cross_ratio"] = float(parts[3])
    return out


def read_run_config(run_dir):
    path = os.path.join(run_dir, "run_config.json")
    if not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        return json.load(f)


def logical_blocks_per_epoch(run_config):
    value = run_config.get("aero_logical_blocks_per_epoch")
    if value:
        return float(value)
    shards = float(run_config.get("shards", 1) or 1)
    blocks_per_shard = float(run_config.get("aero_blocks_per_shard_epoch", 1) or 1)
    return max(shards * blocks_per_shard, 1.0)


def ewma(series, span=20):
    return series.ewm(span=span, adjust=False).mean()


def rolling_mean(series, span=20):
    return series.rolling(window=span, min_periods=1).mean()


def weighted_rolling_mean(df, span=20):
    if "total_tx" not in df.columns:
        return rolling_mean(df["u_t"], span)
    weights = df["total_tx"].clip(lower=0)
    numerator = (df["u_t"] * weights).rolling(window=span, min_periods=1).sum()
    denominator = weights.rolling(window=span, min_periods=1).sum().replace(0, np.nan)
    return numerator.divide(denominator).fillna(df["u_t"])


def cstx_average_series(df, span, view):
    if view == "ewma":
        return ewma(df["u_t"], span=span), f"AERO EWMA average (span={span})"
    if view == "rolling":
        return rolling_mean(df["u_t"], span=span), f"AERO rolling average (window={span})"
    if view == "weighted_rolling":
        return weighted_rolling_mean(df, span=span), f"AERO traffic-weighted average (window={span})"
    if view == "cumulative":
        return df["u_t"].expanding(min_periods=1).mean(), "AERO cumulative average"
    return df["u_t"], "AERO"


def cstx_filename_suffix(suffix, view):
    if view == "both":
        return suffix
    return f"_{view}{suffix}"


def prepare_plot_metrics(df, include_drain_epochs, min_total_tx, x_axis, run_config):
    work = df.copy()
    if not include_drain_epochs:
        if "phase" in work.columns:
            work = work[work["phase"].fillna("workload") == "workload"].copy()
        if "total_tx" in work.columns:
            work = work[work["total_tx"] >= min_total_tx].copy()
    work = work.sort_values("epoch").reset_index(drop=True)
    work["active_epoch"] = np.arange(1, len(work) + 1)

    blocks_per_epoch = logical_blocks_per_epoch(run_config)
    work["approx_block_count"] = work["epoch"] * blocks_per_epoch
    work["workload_block_count"] = work["active_epoch"] * blocks_per_epoch

    if x_axis == "block_count":
        suffix_axis = "_blocks"
        return work, "approx_block_count", suffix_axis, "Approx. Block Count"
    if x_axis == "workload_block_count":
        suffix_axis = "_workload_blocks"
        return work, "workload_block_count", suffix_axis, "Approx. Workload Block Count"
    if x_axis == "aero_epoch":
        suffix_axis = "" if include_drain_epochs else "_aero_epoch"
        return work, "epoch", suffix_axis, "AERO Epoch"

    if include_drain_epochs:
        return work, "epoch", "", "AERO Epoch"
    return work, "active_epoch", "_active", f"Workload AERO Epoch (total_tx >= {min_total_tx:g})"


def plot_cstx(figdir, df, span, x_col, suffix, x_label, view):
    plt.figure(figsize=(12, 6))
    if view in ("raw", "both"):
        alpha = 0.35 if view == "both" else 0.9
        plt.plot(df[x_col], df["u_t"], label="AERO raw", alpha=alpha, linewidth=0.9)
    if view == "both" and len(df) >= 3:
        plt.plot(df[x_col], ewma(df["u_t"], span=span), label="AERO trend", linewidth=3.0, color="#ff7f0e")
    if view not in ("raw", "both"):
        avg, label = cstx_average_series(df, span, view)
        plt.plot(df[x_col], avg, label=label, linewidth=3.0, color="#ff7f0e")
    plt.xlabel(x_label)
    plt.ylabel("CSTX Ratio $u_t$" if view in ("raw", "both") else "Average CSTX Ratio $u_t$")
    plt.ylim(0, 1.05)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, f"fig4_cstx_ratio{cstx_filename_suffix(suffix, view)}.png"), dpi=300)
    plt.close()


def plot_cstx_focus(figdir, df, span, x_col, suffix, x_label, ymin, ymax, view):
    plt.figure(figsize=(10, 5))
    if view == "raw" or len(df) < 3:
        plt.plot(df[x_col], df["u_t"], label="AERO", linewidth=2.0, color="#ff7f0e")
    elif view == "both":
        trend = ewma(df["u_t"], span=span)
        plt.plot(df[x_col], trend, label=f"AERO trend (EWMA span={span})", linewidth=3.0, color="#ff7f0e")
    else:
        avg, label = cstx_average_series(df, span, view)
        plt.plot(df[x_col], avg, label=label, linewidth=3.0, color="#ff7f0e")
    plt.axhspan(ymin, ymax, color="#2ca02c", alpha=0.08, label=f"target band [{ymin:.2f}, {ymax:.2f}]")
    plt.xlabel(x_label)
    plt.ylabel("CSTX Ratio $u_t$" if view in ("raw", "both") else "Average CSTX Ratio $u_t$")
    plt.ylim(ymin, ymax)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    name = f"fig4_cstx_ratio_focus_{int(ymin * 100):03d}_{int(ymax * 100):03d}{cstx_filename_suffix(suffix, view)}.png"
    plt.savefig(os.path.join(figdir, name), dpi=300)
    plt.close()


def plot_variance(figdir, df, span, x_col, suffix, x_label):
    var_col = "norm_var_t" if "norm_var_t" in df.columns else "v_t"
    plt.figure(figsize=(12, 6))
    plt.plot(df[x_col], ewma(df[var_col], span=span), label=f"{var_col} EWMA", linewidth=2.5)
    plt.xlabel(x_label)
    plt.ylabel("Normalized shard-load variance" if var_col == "norm_var_t" else "Shard-load variance")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, f"fig6a_variance_ewma{suffix}.png"), dpi=300)
    plt.close()

    plt.figure(figsize=(6, 5))
    plt.boxplot(df[var_col].dropna(), tick_labels=["AERO"])
    plt.ylabel("Normalized shard-load variance" if var_col == "norm_var_t" else "Shard-load variance")
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, f"fig6b_variance_box{suffix}.png"), dpi=300)
    plt.close()


def plot_heatmap(figdir, txm):
    if txm is None or txm.empty:
        return
    nshards = int(max(txm["src"].max(), txm["dst"].max()) + 1)
    matrix = np.zeros((nshards, nshards), dtype=np.float64)
    agg = txm.groupby(["src", "dst"], as_index=False)["count"].sum()
    for _, row in agg.iterrows():
        matrix[int(row["src"]), int(row["dst"])] = row["count"]
    row_sums = matrix.sum(axis=1, keepdims=True)
    row_sums[row_sums == 0] = 1.0
    matrix = matrix / row_sums
    plt.figure(figsize=(6, 5))
    plt.imshow(matrix, aspect="equal")
    plt.colorbar(label="Normalized Tx share")
    plt.xlabel("Receiver shard")
    plt.ylabel("Sender shard")
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, "fig5_heatmap_AERO.png"), dpi=300)
    plt.close()


def plot_reward(figdir, df, span, x_col, suffix, x_label):
    if "norm_var_t" not in df.columns:
        return
    work = df.copy()
    work["baseline_reward"] = -(0.6 * work["u_t"] + 0.4 * work["norm_var_t"])
    plt.figure(figsize=(12, 6))
    plt.plot(work[x_col], work["baseline_reward"], alpha=0.45, label="baseline reward")
    if len(work) >= 3:
        plt.plot(work[x_col], ewma(work["baseline_reward"], span=span), linewidth=2.5, label="baseline trend")
    plt.xlabel(x_label)
    plt.ylabel("Reward")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, f"fig_reward_function{suffix}.png"), dpi=300)
    plt.close()


def plot_tps(figdir, finals):
    if not finals or "tps" not in finals:
        return
    tps = finals["tps"]
    plt.figure(figsize=(3.2, 4.2))
    bars = plt.bar(["AERO"], [tps], width=0.28)
    plt.ylabel("Average TPS")
    plt.ylim(0, max(tps * 1.25, 1))
    for bar in bars:
        height = bar.get_height()
        plt.text(bar.get_x() + bar.get_width() / 2, height + max(tps * 0.03, 0.5), f"{height:.1f}", ha="center", va="bottom")
    plt.tight_layout()
    plt.savefig(os.path.join(figdir, "fig7_tps_bar_AERO_narrow.png"), dpi=300)
    plt.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_dir", default=None, help="Exact run directory containing metrics.csv")
    parser.add_argument("--results_root", default="results/AERO", help="Root containing run-* directories")
    parser.add_argument("--figures_dir", default=None, help="Output figure directory")
    parser.add_argument("--span", type=int, default=20)
    parser.add_argument("--include_drain_epochs", action="store_true", help="Include total_tx=0 drain epochs and save old-style line plot names")
    parser.add_argument("--min_total_tx", type=float, default=500.0, help="Minimum total_tx for default workload-active plots")
    parser.add_argument("--cstx_view", choices=["both", "raw", "ewma", "rolling", "weighted_rolling", "cumulative"], default="both", help="How to plot CSTX ratio")
    parser.add_argument("--x_axis", choices=["active_epoch", "aero_epoch", "block_count", "workload_block_count"], default="active_epoch", help="X-axis for time-series plots")
    parser.add_argument("--max_epochs", type=int, default=None, help="Plot only the first N rows after workload filtering")
    parser.add_argument("--cstx_focus_ylim", nargs=2, type=float, default=None, metavar=("YMIN", "YMAX"), help="Also save a zoomed CSTX trend plot with this y-axis range")
    args = parser.parse_args()

    run_dir = args.run_dir or latest_run(args.results_root)
    figdir = args.figures_dir or os.path.join(run_dir, "figures")
    ensure_dir(figdir)

    metrics = read_metrics(run_dir)
    run_config = read_run_config(run_dir)
    metrics, x_col, suffix, x_label = prepare_plot_metrics(metrics, args.include_drain_epochs, args.min_total_tx, args.x_axis, run_config)
    if metrics.empty:
        raise ValueError("no metrics remain after filtering; lower --min_total_tx or use --include_drain_epochs to debug")
    if args.max_epochs is not None:
        if args.max_epochs <= 0:
            raise ValueError("--max_epochs must be greater than zero")
        metrics = metrics.head(args.max_epochs).copy()
    txm = read_tx_matrix(run_dir)
    if txm is not None and args.max_epochs is not None:
        selected_epochs = set(metrics["epoch"].tolist())
        txm = txm[txm["epoch"].isin(selected_epochs)].copy()
    finals = read_final_metrics(run_dir)
    if args.max_epochs is not None and "tps_t" in metrics.columns:
        finals["tps"] = float(metrics["tps_t"].mean())

    plot_cstx(figdir, metrics, args.span, x_col, suffix, x_label, args.cstx_view)
    if args.cstx_focus_ylim is not None:
        ymin, ymax = args.cstx_focus_ylim
        if ymin >= ymax:
            raise ValueError("--cstx_focus_ylim requires YMIN < YMAX")
        plot_cstx_focus(figdir, metrics, args.span, x_col, suffix, x_label, ymin, ymax, args.cstx_view)
    plot_variance(figdir, metrics, args.span, x_col, suffix, x_label)
    plot_heatmap(figdir, txm)
    plot_reward(figdir, metrics, args.span, x_col, suffix, x_label)
    plot_tps(figdir, finals)
    print(f"Saved figures to: {os.path.abspath(figdir)}")
    print(f"Plotted {len(metrics)} {'all' if args.include_drain_epochs else 'workload'} metric rows")


if __name__ == "__main__":
    main()
