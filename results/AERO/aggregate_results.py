"""
aggregate_results.py
Aggregates final_metrics.csv and metrics.csv from multiple AERO run
directories into a summary table with mean ± std across seeds.

Usage:
    # Summarise all runs in results/AERO/
    python results/AERO/aggregate_results.py

    # Summarise specific conditions by regex on run dir name
    python results/AERO/aggregate_results.py --condition constrained --condition noop_baseline

    # Compare two specific run directories explicitly
    python results/AERO/aggregate_results.py --runs run-20260609-115653-baseline run-20260612-103639

Output:
    - Console table (markdown)
    - results/AERO/experiment_summary.csv
    - results/AERO/experiment_summary.md
"""

import argparse
import csv
import os
import re
import sys
from pathlib import Path
from typing import Optional


SCRIPT_DIR = Path(__file__).parent
RESULTS_DIR = SCRIPT_DIR  # results/AERO/


def load_final_metrics(run_dir: Path) -> Optional[dict]:
    """Load final_metrics.csv from a run directory."""
    path = run_dir / "final_metrics.csv"
    if not path.exists():
        return None
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line.startswith("final_metrics,"):
                parts = line.split(",")
                if len(parts) >= 5:
                    try:
                        return {
                            "tps": float(parts[1]),
                            "latency": float(parts[2]),
                            "cstx_ratio": float(parts[3]),
                            "tx_count": float(parts[4]),
                        }
                    except ValueError:
                        pass
    return None


def load_run_config(run_dir: Path) -> dict:
    """Load run_config.json, return {} if missing."""
    import json
    path = run_dir / "run_config.json"
    if not path.exists():
        return {}
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return {}


def load_workload_weighted_cstx(run_dir: Path) -> Optional[float]:
    """Compute traffic-weighted CSTX ratio from workload-phase epochs."""
    path = run_dir / "metrics.csv"
    if not path.exists():
        return None
    total_u_weighted = 0.0
    total_n = 0.0
    try:
        with open(path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                try:
                    phase = row.get("phase", "").strip()
                    if phase != "workload":
                        continue
                    u_t = float(row["u_t"])
                    n = float(row["total_tx"])
                    if n < 500:
                        continue
                    total_u_weighted += u_t * n
                    total_n += n
                except (KeyError, ValueError):
                    pass
    except Exception:
        return None
    if total_n <= 0:
        return None
    return total_u_weighted / total_n


def collect_runs(run_dirs: list[Path]) -> list[dict]:
    """Load metrics from each run directory."""
    rows = []
    for run_dir in run_dirs:
        if not run_dir.is_dir():
            continue
        final = load_final_metrics(run_dir)
        if final is None:
            print(f"  [skip] {run_dir.name}: no final_metrics.csv")
            continue
        cfg = load_run_config(run_dir)
        weighted_cstx = load_workload_weighted_cstx(run_dir)
        row = {
            "run": run_dir.name,
            "reward_mode": cfg.get("reward_mode", ""),
            "ppo_seed": cfg.get("ppo_seed", ""),
            "git_commit": cfg.get("git_commit", "")[:10],
            "git_dirty": cfg.get("git_dirty", ""),
            "noop_only": cfg.get("noop_only", False),
            "shards": cfg.get("shards", ""),
            "nodes_per_shard": cfg.get("nodes_per_shard", ""),
            "block_size": cfg.get("block_size", ""),
            "block_interval_ms": cfg.get("block_interval_ms", ""),
            "total_data_size": cfg.get("total_data_size", ""),
            "final_tps": final["tps"],
            "final_latency": final["latency"],
            "final_cstx": final["cstx_ratio"],
            "tx_count": final["tx_count"],
            "workload_weighted_cstx": weighted_cstx,
        }
        rows.append(row)
    return rows


def group_by_condition(rows: list[dict]) -> dict[str, list[dict]]:
    """Group rows by (reward_mode, noop_only) condition key."""
    groups: dict[str, list[dict]] = {}
    for row in rows:
        if row["noop_only"]:
            key = "noop_baseline"
        elif row["reward_mode"]:
            key = row["reward_mode"]
        else:
            key = "unknown"
        groups.setdefault(key, []).append(row)
    return groups


def mean_std(values: list[float]) -> tuple[float, float]:
    if not values:
        return float("nan"), float("nan")
    n = len(values)
    m = sum(values) / n
    if n == 1:
        return m, 0.0
    variance = sum((v - m) ** 2 for v in values) / (n - 1)
    return m, variance ** 0.5


def format_ms(m: float, s: float) -> str:
    if s == 0.0:
        return f"{m:.4f}"
    return f"{m:.4f} ± {s:.4f}"


def summarise(groups: dict[str, list[dict]]) -> list[dict]:
    summary = []
    for condition, rows in sorted(groups.items()):
        tps_vals = [r["final_tps"] for r in rows if r["final_tps"] is not None]
        cstx_vals = [r["final_cstx"] for r in rows if r["final_cstx"] is not None]
        lat_vals = [r["final_latency"] for r in rows if r["final_latency"] is not None]
        wcstx_vals = [r["workload_weighted_cstx"] for r in rows if r["workload_weighted_cstx"] is not None]

        tps_m, tps_s = mean_std(tps_vals)
        cstx_m, cstx_s = mean_std(cstx_vals)
        lat_m, lat_s = mean_std(lat_vals)
        wcstx_m, wcstx_s = mean_std(wcstx_vals)

        summary.append({
            "condition": condition,
            "n_runs": len(rows),
            "seeds": ", ".join(str(r["ppo_seed"]) for r in rows),
            "final_tps": format_ms(tps_m, tps_s),
            "final_cstx": format_ms(cstx_m, cstx_s),
            "final_latency_ms": format_ms(lat_m, lat_s),
            "workload_weighted_cstx": format_ms(wcstx_m, wcstx_s),
            # raw for CSV
            "final_tps_mean": tps_m,
            "final_tps_std": tps_s,
            "final_cstx_mean": cstx_m,
            "final_cstx_std": cstx_s,
        })
    return summary


def print_table(summary: list[dict]) -> None:
    cols = ["condition", "n_runs", "seeds", "final_tps", "final_cstx", "workload_weighted_cstx", "final_latency_ms"]
    widths = {c: max(len(c), max((len(str(r[c])) for r in summary), default=0)) for c in cols}
    header = " | ".join(c.ljust(widths[c]) for c in cols)
    sep = "-+-".join("-" * widths[c] for c in cols)
    print()
    print(header)
    print(sep)
    for row in summary:
        print(" | ".join(str(row[c]).ljust(widths[c]) for c in cols))
    print()


def write_csv(summary: list[dict], path: Path) -> None:
    fields = ["condition", "n_runs", "seeds",
              "final_tps_mean", "final_tps_std",
              "final_cstx_mean", "final_cstx_std",
              "workload_weighted_cstx", "final_latency_ms"]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(summary)
    print(f"Saved: {path}")


def write_markdown(summary: list[dict], path: Path) -> None:
    cols = ["condition", "n_runs", "seeds", "final_tps", "final_cstx",
            "workload_weighted_cstx", "final_latency_ms"]
    lines = []
    lines.append("# AERO-Plus Experiment Summary\n")
    lines.append("| " + " | ".join(cols) + " |")
    lines.append("|" + "|".join("---" for _ in cols) + "|")
    for row in summary:
        lines.append("| " + " | ".join(str(row[c]) for c in cols) + " |")
    lines.append("")
    path.write_text("\n".join(lines))
    print(f"Saved: {path}")


def main():
    parser = argparse.ArgumentParser(description="Aggregate AERO-Plus experiment results")
    parser.add_argument("--condition", action="append", dest="conditions",
                        help="Filter by reward_mode substring (repeatable); default: all")
    parser.add_argument("--runs", nargs="+", dest="run_names",
                        help="Explicit run directory names (relative to results/AERO/)")
    args = parser.parse_args()

    if args.run_names:
        run_dirs = [RESULTS_DIR / name for name in args.run_names]
    else:
        run_dirs = sorted([d for d in RESULTS_DIR.iterdir() if d.is_dir() and d.name.startswith("run-")])

    print(f"Scanning {len(run_dirs)} run director{'y' if len(run_dirs)==1 else 'ies'}…")
    rows = collect_runs(run_dirs)

    if not rows:
        print("No valid runs found.")
        sys.exit(1)

    groups = group_by_condition(rows)

    if args.conditions:
        groups = {k: v for k, v in groups.items()
                  if any(c.lower() in k.lower() for c in args.conditions)}
        if not groups:
            print(f"No runs matched conditions: {args.conditions}")
            sys.exit(1)

    summary = summarise(groups)

    print_table(summary)

    out_csv = RESULTS_DIR / "experiment_summary.csv"
    out_md = RESULTS_DIR / "experiment_summary.md"
    write_csv(summary, out_csv)
    write_markdown(summary, out_md)


if __name__ == "__main__":
    main()
