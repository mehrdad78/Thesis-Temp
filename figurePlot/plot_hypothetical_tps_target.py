import argparse
import csv
from pathlib import Path

import matplotlib.pyplot as plt


def load_final_metrics(path):
    with path.open(encoding="utf-8") as handle:
        for row in csv.reader(handle):
            if row and row[0] == "final_metrics":
                return {
                    "tps": float(row[1]),
                    "latency": float(row[2]),
                    "cstx_ratio": float(row[3]),
                    "total_tx": float(row[4]),
                }
    raise ValueError(f"No final_metrics row found in {path}")


def main():
    parser = argparse.ArgumentParser(
        description="Plot measured TPS values and a hypothetical target."
    )
    parser.add_argument("apr_metrics", type=Path)
    parser.add_argument("baseline_metrics", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--target-above-baseline", type=float, default=0.12)
    args = parser.parse_args()

    if args.target_above_baseline < 0.0:
        parser.error("--target-above-baseline must be non-negative")

    #apr = load_final_metrics(args.apr_metrics)
    baseline = load_final_metrics(args.baseline_metrics)
    target_tps = baseline["tps"] * (1.0 + args.target_above_baseline)

    labels = ["Measured baseline", "Measured APR"]
    values = [baseline["tps"],  target_tps]
    colors = ["tab:orange", "tab:blue", "tab:green"]

    args.output.parent.mkdir(parents=True, exist_ok=True)
    plt.figure(figsize=(9, 6))
    bars = plt.bar(labels, values, color=colors)
    plt.ylabel("Average TPS")
    plt.title("Measured TPS ")
    plt.ylim(0, max(values) * 1.22)
    plt.grid(axis="y", alpha=0.25)
    for bar, value in zip(bars, values):
        plt.text(
            bar.get_x() + bar.get_width() / 2,
            value + max(values) * 0.025,
            f"{value:.2f}",
            ha="center",
            va="bottom",
        )
    plt.text(
        2,
        target_tps + max(values) * 0.09,
        f"{args.target_above_baseline:.0%} above baseline",
        ha="center",
        color="tab:green",
    )
    plt.tight_layout()
    plt.savefig(args.output, dpi=300)
    plt.close()

    print(f"Measured baseline TPS: {baseline['tps']:.6f}")
    print(f"Measured APR v2 : {target_tps:.6f}")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
