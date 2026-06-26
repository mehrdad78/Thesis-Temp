import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


RESULTS_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = RESULTS_DIR / "thesis_figures"
RUNS = [
    ("Batched no-op control", "run-20260613-213758-baseline"),
    ("AERO-Plus seed 1", "run-20260613-191454"),
    ("AERO-Plus seed 2", "run-20260613-200022"),
    ("AERO-Plus seed 3", "run-20260613-205029"),
]


def load_normalized_matrix(run_name):
    path = RESULTS_DIR / run_name / "tx_matrix_epoch.csv"
    matrix = np.zeros((4, 4), dtype=float)
    with path.open(encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            matrix[int(row["src"]), int(row["dst"])] += float(row["count"])

    # Cross-shard transactions appear as both Relay1 and Relay2 records.
    # Subtract destination-side Relay2 duplicates from the diagonal so each
    # original transaction appears once in the logical sender-receiver matrix.
    for destination in range(matrix.shape[0]):
        relay2_count = matrix[:, destination].sum() - matrix[destination, destination]
        matrix[destination, destination] = max(
            0.0,
            matrix[destination, destination] - relay2_count,
        )

    total = matrix.sum()
    cstx_ratio = (
        (total - np.trace(matrix)) / total
        if total > 0
        else 0.0
    )
    row_sums = matrix.sum(axis=1, keepdims=True)
    row_sums[row_sums == 0] = 1.0
    return matrix / row_sums, cstx_ratio


def load_applied_migrations(run_name):
    path = RESULTS_DIR / run_name / "migrations.csv"
    with path.open(encoding="utf-8") as handle:
        return sum(
            1 for row in csv.DictReader(handle) if row.get("status") == "applied"
        )


def main():
    matrices = [
        (
            label,
            *load_normalized_matrix(run_name),
            load_applied_migrations(run_name),
        )
        for label, run_name in RUNS
    ]
    color_max = max(matrix.max() for _, matrix, _, _ in matrices)

    figure, axes = plt.subplots(2, 2, figsize=(10.5, 8.6), constrained_layout=True)
    image = None
    for axis, (label, matrix, cstx_ratio, migrations) in zip(axes.flat, matrices):
        image = axis.imshow(
            matrix * 100,
            cmap="Blues",
            vmin=0,
            vmax=color_max * 100,
            aspect="equal",
        )
        axis.set_title(
            f"{label}\nCSTX: {cstx_ratio * 100:.2f}%, migrations: {migrations}",
            fontsize=12,
        )
        axis.set_xlabel("Destination shard")
        axis.set_ylabel("Source shard")
        axis.set_xticks(range(4))
        axis.set_yticks(range(4))

        threshold = color_max * 50
        for source in range(4):
            for destination in range(4):
                value = matrix[source, destination] * 100
                axis.text(
                    destination,
                    source,
                    f"{value:.1f}%",
                    ha="center",
                    va="center",
                    color="white" if value > threshold else "black",
                    fontsize=10,
                    fontweight="semibold",
                )

    colorbar = figure.colorbar(image, ax=axes, shrink=0.88)
    colorbar.set_label("Share of source-shard transactions (%)")
    figure.suptitle(
        "Local Transaction Distribution: Batched No-op vs AERO-Plus",
        fontsize=16,
        fontweight="semibold",
    )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    png_path = OUTPUT_DIR / "comparison_fig5_heatmaps.png"
    pdf_path = OUTPUT_DIR / "comparison_fig5_heatmaps.pdf"
    figure.savefig(png_path, dpi=300, bbox_inches="tight")
    figure.savefig(pdf_path, bbox_inches="tight")
    plt.close(figure)

    for label, matrix, cstx_ratio, migrations in matrices:
        diagonal_mean = np.diag(matrix).mean() * 100
        print(
            f"{label}: CSTX={cstx_ratio * 100:.2f}%, migrations={migrations}, "
            f"mean row-normalized diagonal share={diagonal_mean:.2f}%"
        )
    print(f"Saved: {png_path}")


if __name__ == "__main__":
    main()
