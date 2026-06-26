import csv
import json
from pathlib import Path
from statistics import mean, stdev

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt


RESULTS_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = RESULTS_DIR / "thesis_figures"
SEEDS = (1, 2, 3)

BASELINE_COLOR = "#3569A8"
PLUS_COLOR = "#D97706"
GROUP_LABELS = ["Basic AERO-inspired\n(n=3)", "AERO-Plus\n(n=3)"]


def load_config(run_name):
    path = RESULTS_DIR / run_name / "run_config.json"
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def find_latest_complete_run(profile, seed):
    candidates = sorted(
        RESULTS_DIR.glob(f"run-*-{profile}-seed-{seed}"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    for candidate in candidates:
        config = load_config(candidate.name)
        if (
            config.get("experiment_profile") != profile
            or int(config.get("ppo_seed", -1)) != seed
        ):
            continue
        try:
            load_final_tps(candidate.name)
        except (FileNotFoundError, ValueError):
            continue
        return candidate.name
    raise ValueError(f"No complete {profile} run found for seed {seed}")


def validate_comparable_runs(run_names):
    comparable_keys = [
        "git_commit",
        "shards",
        "nodes_per_shard",
        "block_size",
        "block_interval_ms",
        "inject_speed",
        "total_data_size",
        "tx_batch_size",
        "dataset_file",
    ]
    reference_name = run_names[0]
    reference = load_config(reference_name)
    for run_name in run_names[1:]:
        config = load_config(run_name)
        mismatches = [
            key
            for key in comparable_keys
            if config.get(key) != reference.get(key)
        ]
        if mismatches:
            raise ValueError(
                f"{run_name} differs from {reference_name}: {', '.join(mismatches)}"
            )


def load_final_tps(run_name):
    path = RESULTS_DIR / run_name / "final_metrics.csv"
    with path.open(encoding="utf-8") as handle:
        for row in csv.reader(handle):
            if row and row[0] == "final_metrics" and len(row) >= 5:
                if float(row[4]) != 300000:
                    raise ValueError(f"{run_name} is incomplete: total_tx={row[4]}")
                return float(row[1])
    raise ValueError(f"No final_metrics row found in {path}")


def load_weighted_cstx(run_name):
    path = RESULTS_DIR / run_name / "metrics.csv"
    weighted_sum = 0.0
    total_tx = 0.0
    with path.open(encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            tx_count = float(row["total_tx"])
            if row.get("phase", "").strip() != "workload" or tx_count < 500:
                continue
            weighted_sum += float(row["u_t"]) * tx_count
            total_tx += tx_count
    if total_tx == 0:
        raise ValueError(f"No workload rows found in {path}")
    return weighted_sum / total_tx


def load_normalized_tx_matrix(run_name):
    path = RESULTS_DIR / run_name / "tx_matrix_epoch.csv"
    entries = []
    max_shard = -1
    with path.open(encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            src = int(row["src"])
            dst = int(row["dst"])
            count = float(row["count"])
            entries.append((src, dst, count))
            max_shard = max(max_shard, src, dst)
    if max_shard < 0:
        raise ValueError(f"No transaction matrix rows found in {path}")

    matrix = np.zeros((max_shard + 1, max_shard + 1), dtype=float)
    for src, dst, count in entries:
        matrix[src, dst] += count

    # The collector records a cross-shard transaction once as Relay1
    # (source -> destination) and again as Relay2 on the destination diagonal.
    # Remove Relay2 so this matrix represents logical transactions, matching
    # the sender-to-receiver interpretation used by the paper's Figure 5.
    for dst in range(matrix.shape[0]):
        relay2_count = matrix[:, dst].sum() - matrix[dst, dst]
        matrix[dst, dst] = max(0.0, matrix[dst, dst] - relay2_count)

    row_sums = matrix.sum(axis=1, keepdims=True)
    row_sums[row_sums == 0] = 1.0
    return matrix / row_sums


def load_migration_count(run_name):
    path = RESULTS_DIR / run_name / "migrations.csv"
    with path.open(encoding="utf-8") as handle:
        return sum(
            1
            for row in csv.DictReader(handle)
            if row.get("status", "").strip() == "applied"
        )


def style_axis(axis):
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)
    axis.grid(axis="y", alpha=0.25, linewidth=0.8)
    axis.set_axisbelow(True)


def add_value_labels(axis, bars, values, errors, formatter):
    top = axis.get_ylim()[1]
    for bar, value, error in zip(bars, values, errors):
        axis.text(
            bar.get_x() + bar.get_width() / 2,
            value + error + top * 0.025,
            formatter(value, error),
            ha="center",
            va="bottom",
            fontsize=10,
            fontweight="semibold",
        )


def save_figure(figure, stem):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    figure.savefig(OUTPUT_DIR / f"{stem}.png", dpi=300, bbox_inches="tight")
    figure.savefig(OUTPUT_DIR / f"{stem}.pdf", bbox_inches="tight")
    plt.close(figure)


def group_values(baseline_values, plus_values):
    return (
        [mean(baseline_values), mean(plus_values)],
        [stdev(baseline_values), stdev(plus_values)],
    )


def add_seed_points(axis, baseline_values, plus_values):
    axis.scatter([0] * len(baseline_values), baseline_values, color="black", s=24, zorder=3)
    axis.scatter([1] * len(plus_values), plus_values, color="black", s=24, zorder=3)


def plot_tps(baseline_tps, plus_tps):
    values, errors = group_values(baseline_tps, plus_tps)

    figure, axis = plt.subplots(figsize=(6.5, 5.2))
    bars = axis.bar(
        GROUP_LABELS,
        values,
        yerr=errors,
        capsize=6,
        width=0.58,
        color=[BASELINE_COLOR, PLUS_COLOR],
        edgecolor="black",
        linewidth=0.7,
    )
    add_seed_points(axis, baseline_tps, plus_tps)
    axis.set_ylabel("Final throughput (TPS)")
    axis.set_ylim(0, max(value + error for value, error in zip(values, errors)) * 1.22)
    axis.set_title("Throughput Comparison")
    style_axis(axis)
    add_value_labels(
        axis,
        bars,
        values,
        errors,
        lambda value, error: f"{value:.2f} \u00b1 {error:.2f}",
    )
    figure.tight_layout()
    save_figure(figure, "comparison_tps")


def plot_cstx(baseline_cstx, plus_cstx):
    values, errors = group_values(
        [value * 100 for value in baseline_cstx],
        [value * 100 for value in plus_cstx],
    )

    figure, axis = plt.subplots(figsize=(6.5, 5.2))
    bars = axis.bar(
        GROUP_LABELS,
        values,
        yerr=errors,
        capsize=6,
        width=0.58,
        color=[BASELINE_COLOR, PLUS_COLOR],
        edgecolor="black",
        linewidth=0.7,
    )
    add_seed_points(
        axis,
        [value * 100 for value in baseline_cstx],
        [value * 100 for value in plus_cstx],
    )
    axis.set_ylabel("CSTX ratio (%)")
    axis.set_ylim(0, 85)
    axis.set_title("Cross-Shard Transaction Ratio Comparison")
    style_axis(axis)
    add_value_labels(
        axis,
        bars,
        values,
        errors,
        lambda value, error: f"{value:.2f}% \u00b1 {error:.2f}",
    )
    figure.tight_layout()
    save_figure(figure, "comparison_cstx")


def annotate_heatmap(axis, matrix):
    threshold = matrix.max() * 0.55
    for src in range(matrix.shape[0]):
        for dst in range(matrix.shape[1]):
            value = matrix[src, dst]
            axis.text(
                dst,
                src,
                f"{value:.2f}",
                ha="center",
                va="center",
                color="white" if value > threshold else "black",
                fontsize=10,
                fontweight="semibold",
            )


def plot_heatmap_comparison(baseline_matrices, plus_matrices):
    baseline_mean = np.mean(np.stack(baseline_matrices), axis=0)
    plus_mean = np.mean(np.stack(plus_matrices), axis=0)
    shared_max = max(float(baseline_mean.max()), float(plus_mean.max()))

    figure, axes = plt.subplots(1, 2, figsize=(11.5, 4.8), constrained_layout=True)
    images = []
    for axis, matrix, title in [
        (axes[0], baseline_mean, "Basic AERO-inspired mean (n=3)"),
        (axes[1], plus_mean, "AERO-Plus mean (n=3)"),
    ]:
        image = axis.imshow(
            matrix,
            cmap="Blues",
            vmin=0,
            vmax=shared_max,
            aspect="equal",
        )
        images.append(image)
        annotate_heatmap(axis, matrix)
        axis.set_title(title)
        axis.set_xlabel("Destination shard")
        axis.set_xticks(range(matrix.shape[1]))
        axis.set_yticks(range(matrix.shape[0]))
    axes[0].set_ylabel("Source shard")
    axes[1].set_yticklabels([])

    colorbar = figure.colorbar(images[-1], ax=axes, shrink=0.88, pad=0.03)
    colorbar.set_label("Row-normalized transaction share")
    figure.suptitle("Transaction Distribution by Source and Destination Shard")
    save_figure(figure, "comparison_heatmap")


def plot_migrations(baseline_counts, plus_counts):
    values, errors = group_values(baseline_counts, plus_counts)

    figure, axis = plt.subplots(figsize=(6.5, 5.2))
    bars = axis.bar(
        GROUP_LABELS,
        values,
        yerr=errors,
        capsize=6,
        width=0.58,
        color=[BASELINE_COLOR, PLUS_COLOR],
        edgecolor="black",
        linewidth=0.7,
    )
    add_seed_points(axis, baseline_counts, plus_counts)
    axis.set_ylabel("Applied migration events")
    axis.set_ylim(0, max(values) * 1.28)
    axis.set_title("Migration Count Comparison")
    style_axis(axis)
    add_value_labels(
        axis,
        bars,
        values,
        errors,
        lambda value, error: f"{value:.1f} \u00b1 {error:.1f}",
    )
    figure.tight_layout()
    save_figure(figure, "comparison_migrations")


def main():
    baseline_runs = [
        find_latest_complete_run("baseline", seed) for seed in SEEDS
    ]
    plus_runs = [
        find_latest_complete_run("plus", seed) for seed in SEEDS
    ]
    all_runs = [*baseline_runs, *plus_runs]
    validate_comparable_runs(all_runs)

    baseline_tps = [load_final_tps(run_name) for run_name in baseline_runs]
    plus_tps = [load_final_tps(run_name) for run_name in plus_runs]
    baseline_cstx = [load_weighted_cstx(run_name) for run_name in baseline_runs]
    plus_cstx = [load_weighted_cstx(run_name) for run_name in plus_runs]
    baseline_matrices = [
        load_normalized_tx_matrix(run_name) for run_name in baseline_runs
    ]
    plus_matrices = [
        load_normalized_tx_matrix(run_name) for run_name in plus_runs
    ]
    baseline_migrations = [
        load_migration_count(run_name) for run_name in baseline_runs
    ]
    plus_migrations = [
        load_migration_count(run_name) for run_name in plus_runs
    ]

    plot_tps(baseline_tps, plus_tps)
    plot_cstx(baseline_cstx, plus_cstx)
    plot_heatmap_comparison(baseline_matrices, plus_matrices)
    plot_migrations(baseline_migrations, plus_migrations)

    print(
        "TPS: "
        f"Basic AERO-inspired={mean(baseline_tps):.6f} +/- {stdev(baseline_tps):.6f}, "
        f"AERO-Plus={mean(plus_tps):.6f} +/- {stdev(plus_tps):.6f}"
    )
    print(
        "CSTX: "
        f"Basic AERO-inspired={mean(baseline_cstx):.6f} +/- {stdev(baseline_cstx):.6f}, "
        f"AERO-Plus={mean(plus_cstx):.6f} +/- {stdev(plus_cstx):.6f}"
    )
    print(
        "Migrations: "
        f"Basic AERO-inspired={mean(baseline_migrations):.6f} +/- {stdev(baseline_migrations):.6f}, "
        f"AERO-Plus={mean(plus_migrations):.6f} +/- {stdev(plus_migrations):.6f}"
    )
    print(f"Baseline runs: {', '.join(baseline_runs)}")
    print(f"Plus runs: {', '.join(plus_runs)}")
    print(f"Saved figures to {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
