# Databricks notebook source
import time
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.clustering import KMeans

base_path = "/Volumes/workspace/default/spark_test_storage"

benchmark_df = spark.read.parquet(
    base_path + "/prepared_taxi_data"
)

print("Spark Version:", spark.version)
print("Total Rows:", benchmark_df.count())
print("Total Columns:", len(benchmark_df.columns))

print("Benchmark dataset loaded successfully!")

# COMMAND ----------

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

print("Regression features:", regression_features)
print("Clustering features:", clustering_features)

print("Benchmark configuration ready!")

# COMMAND ----------

from pyspark.ml.evaluation import RegressionEvaluator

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

    evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="rmse"
    )

    rmse = evaluator.evaluate(predictions)

    execution_time = time.perf_counter() - start_time

    return execution_time, rmse

print("Linear Regression benchmark function ready!")

# COMMAND ----------

from pyspark.ml.evaluation import ClusteringEvaluator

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

    evaluator = ClusteringEvaluator(
        featuresCol="scaled_features"
    )

    silhouette = evaluator.evaluate(predictions)

    execution_time = time.perf_counter() - start_time

    return execution_time, silhouette

print("K-Means benchmark function ready!")

# COMMAND ----------

benchmark_results = []

for run_number in range(1, 4):

    lr_time, rmse = benchmark_regression()

    benchmark_results.append(
        ("Linear Regression", run_number, lr_time, rmse)
    )

    print(
        f"Linear Regression - Run {run_number}: "
        f"{lr_time:.4f} seconds"
    )

    km_time, silhouette = benchmark_kmeans()

    benchmark_results.append(
        ("K-Means", run_number, km_time, silhouette)
    )

    print(
        f"K-Means - Run {run_number}: "
        f"{km_time:.4f} seconds"
    )

benchmark_results_df = spark.createDataFrame(
    benchmark_results,
    ["algorithm", "run_number", "execution_time", "metric_value"]
)

benchmark_results_df.show(truncate=False)

print("All benchmark tests completed successfully!")

# COMMAND ----------

from pyspark.sql import functions as F

performance_data = [
    ("Small", "Linear Regression", 14.6859, 6.6322, 6.3038),
    ("Small", "K-Means", 16.6419, 11.1899, 10.6654),

    ("Medium", "Linear Regression", 14.7695, 7.2194, 6.7858),
    ("Medium", "K-Means", 16.9548, 11.2823, 10.9277),

    ("Large", "Linear Regression", 15.3093, 6.8869, 6.9075),
    ("Large", "K-Means", 16.8116, 11.4064, 11.3943),

    ("X-Large", "Linear Regression", 16.5114, 6.3313, 6.3813),
    ("X-Large", "K-Means", 16.6625, 12.1439, 10.9149)
]

performance_df = spark.createDataFrame(
    performance_data,
    ["compute_size", "algorithm", "run_1", "run_2", "run_3"]
)

performance_df = performance_df.withColumn(
    "average_time",
    (F.col("run_1") + F.col("run_2") + F.col("run_3")) / 3
)

baseline_df = performance_df.filter(
    F.col("compute_size") == "Small"
).select(
    "algorithm",
    F.col("average_time").alias("baseline_time")
)

performance_df = performance_df.join(
    baseline_df,
    "algorithm"
)

performance_df = performance_df.withColumn(
    "speedup",
    F.round(F.col("baseline_time") / F.col("average_time"), 4)
)

performance_df = performance_df.withColumn(
    "average_time",
    F.round("average_time", 4)
)

performance_df = performance_df.withColumn(
    "size_order",
    F.when(F.col("compute_size") == "Small", 1)
    .when(F.col("compute_size") == "Medium", 2)
    .when(F.col("compute_size") == "Large", 3)
    .otherwise(4)
)

performance_df = performance_df.orderBy(
    "size_order", "algorithm"
).drop("size_order", "baseline_time")

performance_df.show(truncate=False)

print("Performance metrics calculated successfully!")

# COMMAND ----------

performance_path = (
    "/Volumes/workspace/default/"
    "spark_test_storage/performance_results"
)

performance_df.write.mode("overwrite").json(
    performance_path + "/metrics"
)

performance_df.coalesce(1).write.mode(
    "overwrite"
).option("header", True).csv(
    performance_path + "/csv"
)

print("Performance results saved successfully!")
print("Storage Path:", performance_path)

# COMMAND ----------

