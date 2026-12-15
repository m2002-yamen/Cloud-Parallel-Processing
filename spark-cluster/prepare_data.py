from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Taxi Data Preparation") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "32") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

taxi_df = spark.read.parquet(
    "/workspace/data/yellow_tripdata_2024-01.parquet"
)

original_count = taxi_df.count()
original_columns = len(taxi_df.columns)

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

for column in [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime"
]:
    taxi_df = taxi_df.withColumn(
        column,
        F.try_to_timestamp(column)
    )

clean_df = taxi_df.dropna(
    subset=[
        "passenger_count",
        "trip_distance",
        "fare_amount"
    ]
).dropDuplicates()

clean_df = clean_df.filter(
    (F.col("passenger_count") > 0) &
    (F.col("trip_distance") > 0) &
    (F.col("trip_distance") <= 100) &
    (F.col("fare_amount") > 0)
)

clean_count = clean_df.count()

prepared_df = clean_df.withColumn(
    "trip_duration_minutes",
    (
        F.unix_timestamp("tpep_dropoff_datetime") -
        F.unix_timestamp("tpep_pickup_datetime")
    ) / 60.0
).withColumn(
    "pickup_hour",
    F.hour("tpep_pickup_datetime")
).withColumn(
    "pickup_day",
    F.dayofweek("tpep_pickup_datetime")
)

prepared_df = prepared_df.filter(
    (F.col("trip_duration_minutes") > 0) &
    (F.col("trip_duration_minutes") <= 180)
)

prepared_df.write.mode("overwrite").parquet(
    "/workspace/data/prepared_taxi_data"
)

saved_df = spark.read.parquet(
    "/workspace/data/prepared_taxi_data"
)

prepared_count = saved_df.count()

print("\n" + "=" * 55)
print("DATA PREPARATION RESULTS")
print("=" * 55)
print("Spark Version:", spark.version)
print("Original Rows:", original_count)
print("Original Columns:", original_columns)
print("Cleaned Rows:", clean_count)
print("Prepared Rows:", prepared_count)
print("Prepared Columns:", len(saved_df.columns))
print("Total Removed Rows:", original_count - prepared_count)
print("Dataset prepared successfully!")
print("=" * 55)

spark.stop()
