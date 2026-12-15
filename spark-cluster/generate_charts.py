import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt

results_dir = Path("results")
charts_dir = results_dir / "charts"
charts_dir.mkdir(exist_ok=True)

with open(results_dir / "performance_summary.csv") as f:
    records = list(csv.DictReader(f))

workers = [1, 2, 4, 8]

algorithms = ["Linear Regression", "K-Means"]

colors = {
    "Linear Regression": "#2563EB",
    "K-Means": "#16A34A"
}

def get_values(algorithm, column):
    return [
        float(next(
            r[column] for r in records
            if int(r["workers"]) == n
            and r["algorithm"] == algorithm
        ))
        for n in workers
    ]

def create_chart(column, title, ylabel, filename):

    fig, ax = plt.subplots(figsize=(10, 6))

    for algorithm in algorithms:

        values = get_values(algorithm, column)

        ax.plot(
            workers,
            values,
            marker="o",
            linewidth=2.5,
            markersize=7,
            color=colors[algorithm],
            label=algorithm
        )

        for x, y in zip(workers, values):
            ax.annotate(
                f"{y:.2f}",
                (x, y),
                textcoords="offset points",
                xytext=(0, 10),
                ha="center",
                fontsize=9
            )

    if column == "speedup":
        ax.plot(
            workers,
            workers,
            linestyle="--",
            color="gray",
            label="Ideal Speedup"
        )

    if column == "efficiency_percent":
        ax.axhline(
            100,
            linestyle="--",
            color="gray",
            label="Ideal Efficiency"
        )

    ax.set_title(title, fontsize=16, fontweight="bold")
    ax.set_xlabel("Number of Spark Workers", fontsize=12)
    ax.set_ylabel(ylabel, fontsize=12)

    ax.set_xticks(workers)
    ax.set_ylim(bottom=0)
    ax.margins(y=0.18)
    ax.grid(True, linestyle="--", alpha=0.3)
    ax.legend()

    fig.text(
        0.5, 0.02,
        "GitHub Codespaces | 4 vCPUs | 2,721,779 records",
        ha="center",
        fontsize=10
    )

    fig.tight_layout(rect=[0, 0.05, 1, 1])

    output = charts_dir / filename
    fig.savefig(output, dpi=300, bbox_inches="tight")
    plt.close(fig)

    print("Created:", output)


create_chart(
    "average_time",
    "Average Execution Time Comparison",
    "Execution Time (seconds)",
    "execution_time.png"
)

create_chart(
    "speedup",
    "Spark Speedup Comparison",
    "Speedup",
    "speedup.png"
)

create_chart(
    "efficiency_percent",
    "Parallel Efficiency Comparison",
    "Efficiency (%)",
    "efficiency.png"
)

print("\nAll performance charts generated successfully!")
