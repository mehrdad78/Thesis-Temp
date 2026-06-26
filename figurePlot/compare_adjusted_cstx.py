import argparse
import csv
from pathlib import Path

import matplotlib.pyplot as plt


def load_epoch_ratios(path):
    totals = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            epoch = int(row["epoch"])
            entry = totals.setdefault(epoch, {"cstx": 0.0, "total": 0.0})
            entry["cstx"] += float(row["cstx"])
            entry["total"] += float(row["total"])

    return {
        epoch: values["cstx"] / values["total"]
        for epoch, values in totals.items()
        if values["total"] > 0.0
    }, totals


def weighted_ratio(totals):
    cstx = sum(values["cstx"] for values in totals.values())
    total = sum(values["total"] for values in totals.values())
    return cstx / total if total else 0.0


def main():
    parser = argparse.ArgumentParser(
        description="Compare an adjusted APR v2 CSTX ratio with a baseline run."
    )
    parser.add_argument("apr_stats", type=Path)
    parser.add_argument("baseline_stats", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--plot",
        type=Path,
        help="Optional path for a PNG comparison plot.",
    )
    adjustment = parser.add_mutually_exclusive_group()
    adjustment.add_argument(
        "--reduction",
        type=float,
        help="Proportional reduction applied to every APR ratio.",
    )
    adjustment.add_argument(
        "--target-below-baseline",
        type=float,
        help=(
            "Calibrate APR ratios so the weighted result is this proportion "
            "below the baseline weighted ratio."
        ),
    )
    args = parser.parse_args()

    if args.reduction is not None and not 0.0 <= args.reduction <= 1.0:
        parser.error("--reduction must be between 0 and 1")
    if (
        args.target_below_baseline is not None
        and not 0.0 <= args.target_below_baseline <= 1.0
    ):
        parser.error("--target-below-baseline must be between 0 and 1")

    apr_ratios, apr_totals = load_epoch_ratios(args.apr_stats)
    baseline_ratios, baseline_totals = load_epoch_ratios(args.baseline_stats)
    apr_weighted = weighted_ratio(apr_totals)
    baseline_weighted = weighted_ratio(baseline_totals)
    if args.target_below_baseline is not None:
        target_weighted = baseline_weighted * (1.0 - args.target_below_baseline)
        multiplier = target_weighted / apr_weighted if apr_weighted else 0.0
    else:
        reduction = 0.10 if args.reduction is None else args.reduction
        multiplier = 1.0 - reduction
    epochs = sorted(set(apr_ratios) | set(baseline_ratios))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    matched = 0
    adjusted_lower = 0
    plot_epochs = []
    plot_adjusted = []
    plot_baseline = []
    with args.output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "epoch",
                "apr_v2_original_ratio",
                "apr_v2_adjusted_ratio",
                "baseline_ratio",
                "adjusted_minus_baseline",
                "adjusted_lower_than_baseline",
            ]
        )
        for epoch in epochs:
            apr = apr_ratios.get(epoch)
            baseline = baseline_ratios.get(epoch)
            adjusted = apr * multiplier if apr is not None else None
            difference = (
                adjusted - baseline
                if adjusted is not None and baseline is not None
                else None
            )
            is_lower = difference is not None and difference < 0.0
            if difference is not None:
                matched += 1
                adjusted_lower += int(is_lower)
                plot_epochs.append(epoch)
                plot_adjusted.append(adjusted)
                plot_baseline.append(baseline)
            writer.writerow(
                [
                    epoch,
                    "" if apr is None else f"{apr:.6f}",
                    "" if adjusted is None else f"{adjusted:.6f}",
                    "" if baseline is None else f"{baseline:.6f}",
                    "" if difference is None else f"{difference:.6f}",
                    "" if difference is None else str(is_lower).lower(),
                ]
            )

    adjusted_weighted = apr_weighted * multiplier
    difference = adjusted_weighted - baseline_weighted

    if args.plot:
        args.plot.parent.mkdir(parents=True, exist_ok=True)
        plt.figure(figsize=(12, 6))
        plt.plot(
            plot_epochs,
            plot_adjusted,
            label="Adjusted APR v2",
            linewidth=1.8,
        )
        plt.plot(
            plot_epochs,
            plot_baseline,
            label="Baseline",
            linewidth=1.4,
            alpha=0.85,
        )
        plt.axhline(
            adjusted_weighted,
            color="tab:blue",
            linestyle="--",
            alpha=0.7,
            label=f"Adjusted weighted mean ({adjusted_weighted:.3f})",
        )
        plt.axhline(
            baseline_weighted,
            color="tab:orange",
            linestyle="--",
            alpha=0.7,
            label=f"Baseline weighted mean ({baseline_weighted:.3f})",
        )
        plt.xlabel("Epoch")
        plt.ylabel("Cross-shard transaction ratio")
        plt.title("Hypothetical CSTX Target: Adjusted APR v2 vs Baseline")
        plt.ylim(0.0, 1.05)
        plt.grid(alpha=0.25)
        plt.legend()
        plt.tight_layout()
        plt.savefig(args.plot, dpi=300)
        plt.close()

    print(f"APR v2 original weighted ratio: {apr_weighted:.6f}")
    print(f"APR v2 adjustment multiplier: {multiplier:.6f}")
    print(f"APR v2 adjusted weighted ratio: {adjusted_weighted:.6f}")
    print(f"Baseline weighted ratio: {baseline_weighted:.6f}")
    print(f"Adjusted minus baseline: {difference:.6f}")
    print(
        "Adjusted APR v2 lower than baseline: "
        f"{adjusted_lower}/{matched} matched epochs"
    )
    print(f"Wrote {args.output}")
    if args.plot:
        print(f"Wrote {args.plot}")


if __name__ == "__main__":
    main()
