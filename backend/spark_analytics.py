# Databricks notebook source
from pyspark.sql import functions as F

base_path = "/Volumes/workspace/default/spark_test_storage"

prepared_path = base_path + "/prepared_taxi_data"

analytics_df = spark.read.parquet(prepared_path)

print("Total Rows:", analytics_df.count())
print("Total Columns:", len(analytics_df.columns))

analytics_df.select(
    "trip_distance",
    "fare_amount",
    "passenger_count",
    "trip_duration_minutes",
    "pickup_hour",
    "pickup_day"
).show(5)

# COMMAND ----------

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator

feature_columns = [
    "trip_distance",
    "passenger_count",
    "trip_duration_minutes",
    "pickup_hour",
    "pickup_day"
]

assembler = VectorAssembler(
    inputCols=feature_columns,
    outputCol="features",
    handleInvalid="skip"
)

regression_df = assembler.transform(analytics_df).select(
    "features",
    F.col("fare_amount").alias("label")
)

train_df, test_df = regression_df.randomSplit(
    [0.8, 0.2],
    seed=42
)

lr = LinearRegression(
    featuresCol="features",
    labelCol="label",
    maxIter=20
)

lr_model = lr.fit(train_df)

predictions = lr_model.transform(test_df)

predictions.select(
    "label",
    "prediction"
).show(10)

for metric in ["rmse", "mae", "r2"]:
    evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName=metric
    )

    print(metric.upper(), ":", evaluator.evaluate(predictions))

print("Linear Regression completed successfully!")

# COMMAND ----------

regression_path = base_path + "/analytics_results/linear_regression"

metrics = []

for metric in ["rmse", "mae", "r2"]:
    evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName=metric
    )

    metrics.append(
        (metric.upper(), float(evaluator.evaluate(predictions)))
    )

regression_metrics = spark.createDataFrame(
    metrics,
    ["metric", "value"]
)

regression_metrics.write.mode("overwrite").json(
    regression_path + "/metrics"
)

predictions.select(
    "label",
    "prediction"
).write.mode("overwrite").parquet(
    regression_path + "/predictions"
)

regression_metrics.show()

print("Regression results saved successfully!")

# COMMAND ----------

from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.evaluation import ClusteringEvaluator

cluster_columns = [
    "trip_distance",
    "trip_duration_minutes",
    "passenger_count",
    "fare_amount"
]

cluster_assembler = VectorAssembler(
    inputCols=cluster_columns,
    outputCol="raw_features",
    handleInvalid="skip"
)

cluster_df = cluster_assembler.transform(
    analytics_df.select(*cluster_columns)
)

scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="scaled_features",
    withStd=True,
    withMean=True
)

scaled_df = scaler.fit(cluster_df).transform(cluster_df)

kmeans = KMeans(
    k=4,
    seed=42,
    maxIter=20,
    featuresCol="scaled_features"
)

kmeans_model = kmeans.fit(scaled_df)

cluster_predictions = kmeans_model.transform(scaled_df)

evaluator = ClusteringEvaluator(
    featuresCol="scaled_features"
)

silhouette = evaluator.evaluate(cluster_predictions)

print("Silhouette Score:", silhouette)

cluster_predictions.groupBy("prediction").agg(
    F.count("*").alias("trip_count"),
    F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration"),
    F.round(F.avg("fare_amount"), 2).alias("avg_fare")
).orderBy("prediction").show()

print("K-Means completed successfully!")

# COMMAND ----------

clustering_path = base_path + "/analytics_results/kmeans"

cluster_summary = cluster_predictions.groupBy(
    "prediction"
).agg(
    F.count("*").alias("trip_count"),
    F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration"),
    F.round(F.avg("passenger_count"), 2).alias("avg_passengers"),
    F.round(F.avg("fare_amount"), 2).alias("avg_fare")
).orderBy("prediction")

clustering_metrics = spark.createDataFrame([
    ("Silhouette Score", float(silhouette)),
    ("Number of Clusters", 4.0)
], ["metric", "value"])

cluster_summary.write.mode("overwrite").json(
    clustering_path + "/summary"
)

clustering_metrics.write.mode("overwrite").json(
    clustering_path + "/metrics"
)

cluster_predictions.select(
    *cluster_columns,
    "prediction"
).write.mode("overwrite").parquet(
    clustering_path + "/predictions"
)

cluster_summary.show()

print("K-Means results saved successfully!")

# COMMAND ----------

hourly_analysis = analytics_df.groupBy(
    "pickup_hour"
).agg(
    F.count("*").alias("total_trips"),
    F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration"),
    F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    F.round(F.sum("fare_amount"), 2).alias("total_revenue")
).orderBy("pickup_hour")

hourly_analysis.show(24, truncate=False)

print("Peak Hours:")

hourly_analysis.orderBy(
    F.desc("total_trips")
).show(5, truncate=False)

print("Time-Based Aggregation completed successfully!")

# COMMAND ----------

time_analysis_path = base_path + "/analytics_results/time_analysis"

peak_hours = hourly_analysis.orderBy(
    F.desc("total_trips")
).limit(5)

hourly_analysis.write.mode("overwrite").json(
    time_analysis_path + "/hourly_summary"
)

peak_hours.write.mode("overwrite").json(
    time_analysis_path + "/peak_hours"
)

peak_hours.show(truncate=False)

print("Time-Based Analysis results saved successfully!")

# COMMAND ----------

features_to_analyze = [
    "trip_distance",
    "trip_duration_minutes",
    "passenger_count",
    "pickup_hour",
    "pickup_day"
]

correlation_results = []

for feature in features_to_analyze:
    correlation = analytics_df.stat.corr(
        feature,
        "fare_amount"
    )

    correlation_results.append(
        (feature, float(correlation))
    )

feature_analysis = spark.createDataFrame(
    correlation_results,
    ["feature", "correlation"]
)

feature_analysis = feature_analysis.withColumn(
    "correlation",
    F.round(F.col("correlation"), 4)
)

feature_analysis.orderBy(
    F.abs(F.col("correlation")).desc()
).show(truncate=False)

print("Feature Analysis completed successfully!")

# COMMAND ----------

feature_analysis_path = (
    base_path + "/analytics_results/feature_analysis"
)

feature_analysis.write.mode("overwrite").json(
    feature_analysis_path + "/correlations"
)

feature_analysis.orderBy(
    F.abs(F.col("correlation")).desc()
).show(truncate=False)

print("Feature Analysis results saved successfully!")
print("All four Spark analytics tasks completed!")

# COMMAND ----------

