import json
import csv
import math
import statistics
from pathlib import Path

results_dir = Path("results")
records = []

for file in sorted(results_dir.glob("benchmark_*.log")):
    for line in file.read_text().splitlines():
        if line.startswith("RESULT_JSON:"):
            records.append(
                json.loads(line.split("RESULT_JSON:", 1)[1])
            )

algorithms = ["Linear Regression", "K-Means"]
worker_counts = [1, 2, 4, 8]

expected = {
    (n, algorithm, run)
    for n in worker_counts
    for algorithm in algorithms
    for run in range(1, 4)
}

actual = {
    (r["workers"], r["algorithm"], r["run"])
    for r in records
}

if len(records) != 24 or actual != expected:
    raise RuntimeError("Missing or duplicated benchmark results")

if any(
    not math.isfinite(r["execution_time"])
    or r["execution_time"] <= 0
    or not math.isfinite(r["metric_value"])
    for r in records
):
    raise RuntimeError("Invalid benchmark values")

records.sort(
    key=lambda r: (r["workers"], r["algorithm"], r["run"])
)

summary = []
baseline = {}

for algorithm in algorithms:
    baseline[algorithm] = statistics.mean(
        r["execution_time"]
        for r in records
        if r["workers"] == 1
        and r["algorithm"] == algorithm
    )

for n in worker_counts:
    for algorithm in algorithms:

        group = sorted(
            [
                r for r in records
                if r["workers"] == n
                and r["algorithm"] == algorithm
            ],
            key=lambda r: r["run"]
        )

        times = [r["execution_time"] for r in group]
        average = statistics.mean(times)
        speedup = baseline[algorithm] / average
        efficiency = speedup / n * 100

        summary.append({
            "workers": n,
            "algorithm": algorithm,
            "run_1": round(times[0], 4),
            "run_2": round(times[1], 4),
            "run_3": round(times[2], 4),
            "average_time": round(average, 4),
            "speedup": round(speedup, 4),
            "efficiency_percent": round(efficiency, 4),
            "average_metric": round(
                statistics.mean(
                    r["metric_value"] for r in group
                ), 6
            )
        })

with open(results_dir / "raw_results.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(records[0]))
    writer.writeheader()
    writer.writerows(records)

with open(results_dir / "performance_summary.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)

with open(results_dir / "performance_summary.json", "w") as f:
    json.dump(summary, f, indent=4)

print("=" * 85)
print("FINAL SPARK PERFORMANCE AND EFFICIENCY RESULTS")
print("=" * 85)
print("Validated Benchmark Records:", len(records))
print()

print(f"{'Workers':<9}{'Algorithm':<22}{'Avg Time (s)':>14}{'Speedup':>12}{'Efficiency':>14}")
print("-" * 85)

for r in summary:
    print(
        f"{r['workers']:<9}"
        f"{r['algorithm']:<22}"
        f"{r['average_time']:>14.4f}"
        f"{r['speedup']:>12.4f}"
        f"{r['efficiency_percent']:>13.2f}%"
    )

print("=" * 85)
print("All 24 benchmark records validated successfully!")
print("Performance results saved successfully!")
