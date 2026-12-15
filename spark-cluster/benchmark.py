import sys
import time
import json
import statistics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import (
    RegressionEvaluator,
    ClusteringEvaluator
)

workers = int(sys.argv[1])

spark = SparkSession.builder \
    .appName(f"Spark Benchmark - {workers} Workers") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "32") \
    .config("spark.sql.files.maxPartitionBytes", "4194304") \
    .config("spark.dynamicAllocation.enabled", "false") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")

def verify_executors():
    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:
        executors = (
            sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        )

        if executors == workers:
            print("Verified Active Executors:", executors, flush=True)
            return

        time.sleep(2)

    raise RuntimeError(
        f"Expected {workers} executors, found {executors}"
    )

verify_executors()

benchmark_df = spark.read.parquet(
    "/workspace/data/prepared_taxi_data"
)

total_rows = benchmark_df.count()

if total_rows != 2721779:
    raise RuntimeError("Unexpected dataset row count")

print("=" * 60)
print("SPARK PERFORMANCE BENCHMARK")
print("Spark Version:", spark.version)
print("Workers:", workers)
print("Total Rows:", total_rows)
print("Total Columns:", len(benchmark_df.columns))
print("=" * 60, flush=True)

regression_features = [
    "trip_distance",
    "passenger_count",
    "trip_duration_minutes",
    "pickup_hour",
    "pickup_day"
]

clustering_features = [
    "trip_distance",
    "trip_duration_minutes",
    "passenger_count",
    "fare_amount"
]

regression_assembler = VectorAssembler(
    inputCols=regression_features,
    outputCol="features",
    handleInvalid="skip"
)

clustering_assembler = VectorAssembler(
    inputCols=clustering_features,
    outputCol="raw_features",
    handleInvalid="skip"
)

def benchmark_regression():

    start_time = time.perf_counter()

    regression_data = regression_assembler.transform(
        benchmark_df
    ).select(
        "features",
        F.col("fare_amount").alias("label")
    )

    train_data, test_data = regression_data.randomSplit(
        [0.8, 0.2],
        seed=42
    )

    model = LinearRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=20
    ).fit(train_data)

    predictions = model.transform(test_data)

    rmse = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="rmse"
    ).evaluate(predictions)

    return time.perf_counter() - start_time, rmse


def benchmark_kmeans():

    start_time = time.perf_counter()

    cluster_data = clustering_assembler.transform(
        benchmark_df.select(*clustering_features)
    )

    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withStd=True,
        withMean=True
    )

    scaled_data = scaler.fit(cluster_data).transform(
        cluster_data
    )

    model = KMeans(
        k=4,
        seed=42,
        maxIter=20,
        featuresCol="scaled_features"
    ).fit(scaled_data)

    predictions = model.transform(scaled_data)

    silhouette = ClusteringEvaluator(
        featuresCol="scaled_features"
    ).evaluate(predictions)

    return time.perf_counter() - start_time, silhouette


results = []

for run in range(1, 4):

    for algorithm, function in [
        ("Linear Regression", benchmark_regression),
        ("K-Means", benchmark_kmeans)
    ]:

        verify_executors()

        print(
            f"Starting {algorithm} - Run {run}",
            flush=True
        )

        execution_time, metric = function()

        verify_executors()

        result = {
            "workers": workers,
            "algorithm": algorithm,
            "run": run,
            "execution_time": execution_time,
            "metric_value": metric
        }

        results.append(result)

        print(
            f"{algorithm} | Workers: {workers} | "
            f"Run: {run} | Time: {execution_time:.4f}s | "
            f"Metric: {metric:.6f}",
            flush=True
        )

        print("RESULT_JSON:", json.dumps(result), flush=True)


print("\n" + "=" * 60)
print("FINAL BENCHMARK RESULTS")
print("=" * 60)

for algorithm in ["Linear Regression", "K-Means"]:

    times = [
        row["execution_time"]
        for row in results
        if row["algorithm"] == algorithm
    ]

    print("Algorithm:", algorithm)
    print("Workers:", workers)

    for i, value in enumerate(times, 1):
        print(f"Run {i}: {value:.4f} seconds")

    print(f"Average Time: {statistics.mean(times):.4f} seconds")
    print("-" * 60)

print("All benchmark tests completed successfully!", flush=True)

spark.stop()
