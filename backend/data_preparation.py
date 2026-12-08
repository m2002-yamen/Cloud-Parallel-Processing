# Databricks notebook source
dbutils.widgets.text(
    "dataset_path",
    "/Volumes/workspace/default/spark_test_storage/yellow_tripdata_2024-01.parquet"
)

dataset_path = dbutils.widgets.get("dataset_path")

if dataset_path.lower().endswith(".csv"):

    taxi_df = spark.read.csv(
        dataset_path,
        header=True,
        inferSchema=True
    )

elif dataset_path.lower().endswith(".parquet"):

    taxi_df = spark.read.parquet(dataset_path)

elif dataset_path.lower().endswith(".json"):

    taxi_df = spark.read.json(dataset_path)

else:
    raise ValueError("Unsupported file format")

print("Dataset Path:", dataset_path)
print("Total Rows:", taxi_df.count())
print("Total Columns:", len(taxi_df.columns))

taxi_df.show(5)
taxi_df.printSchema()

print("Dataset loaded successfully!")

# COMMAND ----------

required_columns = [
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime"
]

missing_columns = [
    column for column in required_columns
    if column not in taxi_df.columns
]

if missing_columns:
    raise ValueError(
        "Missing required columns: " + ", ".join(missing_columns)
    )

print("Dataset validation successful!")
print("All required columns are available.")

# COMMAND ----------

from pyspark.sql import functions as F

numeric_columns = [
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount"
]

for column in numeric_columns:
    taxi_df = taxi_df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS DOUBLE)")
    )

taxi_df = taxi_df.withColumn(
    "tpep_pickup_datetime",
    F.try_to_timestamp("tpep_pickup_datetime")
)

taxi_df = taxi_df.withColumn(
    "tpep_dropoff_datetime",
    F.try_to_timestamp("tpep_dropoff_datetime")
)

taxi_df.printSchema()

print("Data type conversion completed successfully!")

# COMMAND ----------

from pyspark.sql import functions as F

total_rows = taxi_df.count()

missing_values = taxi_df.agg(*[
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in taxi_df.columns
])

missing_values.show(truncate=False)

missing_percentages = missing_values.select(*[
    F.round(F.col(c) * 100.0 / total_rows, 2).alias(c)
    for c in taxi_df.columns
])

missing_percentages.show(truncate=False)

# COMMAND ----------

numeric_columns = [
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount"
]

statistics_df = taxi_df.select(*numeric_columns).summary(
    "count",
    "mean",
    "stddev",
    "min",
    "25%",
    "50%",
    "75%",
    "max"
)

statistics_df.show(truncate=False)

# COMMAND ----------

clean_df = taxi_df.dropna(
    subset=[
        "passenger_count",
        "trip_distance",
        "fare_amount"
    ]
)

clean_df = clean_df.dropDuplicates()

clean_df = clean_df.filter(
    (F.col("passenger_count") > 0) &
    (F.col("trip_distance") > 0) &
    (F.col("trip_distance") <= 100) &
    (F.col("fare_amount") > 0)
)

original_count = taxi_df.count()
clean_count = clean_df.count()

print("Original Rows:", original_count)
print("Cleaned Rows:", clean_count)
print("Removed Rows:", original_count - clean_count)

clean_df.show(5)

# COMMAND ----------

prepared_df = clean_df.withColumn(
    "trip_duration_minutes",
    (
        F.unix_timestamp("tpep_dropoff_datetime") -
        F.unix_timestamp("tpep_pickup_datetime")
    ) / 60.0
)

prepared_df = prepared_df.withColumn(
    "pickup_hour",
    F.hour("tpep_pickup_datetime")
)

prepared_df = prepared_df.withColumn(
    "pickup_day",
    F.dayofweek("tpep_pickup_datetime")
)

prepared_df = prepared_df.filter(
    (F.col("trip_duration_minutes") > 0) &
    (F.col("trip_duration_minutes") <= 180)
)

print("Prepared Rows:", prepared_df.count())
print("Prepared Columns:", len(prepared_df.columns))

prepared_df.select(
    "trip_distance",
    "fare_amount",
    "passenger_count",
    "trip_duration_minutes",
    "pickup_hour",
    "pickup_day"
).show(10)

# COMMAND ----------

prepared_path = (
    "/Volumes/workspace/default/"
    "spark_test_storage/prepared_taxi_data"
)

prepared_df.write.mode("overwrite").parquet(
    prepared_path
)

print("Prepared dataset saved successfully!")
print("Storage Path:", prepared_path)

# COMMAND ----------

summary_path = (
    "/Volumes/workspace/default/"
    "spark_test_storage/data_summary"
)

summary_df = spark.createDataFrame([
    ("Original Rows", taxi_df.count()),
    ("Original Columns", len(taxi_df.columns)),
    ("Cleaned Rows", clean_df.count()),
    ("Prepared Rows", prepared_df.count()),
    ("Prepared Columns", len(prepared_df.columns)),
    ("Total Removed Rows", taxi_df.count() - prepared_df.count())
], ["metric", "value"])

summary_df.write.mode("overwrite").json(
    summary_path + "/overview"
)

missing_values.write.mode("overwrite").json(
    summary_path + "/missing_values"
)

missing_percentages.write.mode("overwrite").json(
    summary_path + "/missing_percentages"
)

statistics_df.write.mode("overwrite").json(
    summary_path + "/statistics"
)

summary_df.show(truncate=False)

print("Data summary saved successfully!")

# COMMAND ----------

