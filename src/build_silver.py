from pyspark.sql import SparkSession
from pyspark.sql.functions import col, unix_timestamp

spark = SparkSession.builder.appName("build-silver").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

bronze = spark.read.parquet("data/bronze/yellow_tripdata_2024-01.parquet")

# Keep only trips that make physical sense
clean = bronze.filter(
    (col("trip_distance") > 0)
    & (col("total_amount") > 0)
    & (col("passenger_count") > 0)
)

# Derive trip duration in minutes from the two timestamps
clean = clean.withColumn(
    "trip_duration_min",
    (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60,
)

# Drop trips with impossible duration (clock errors, abandoned meters)
clean = clean.filter((col("trip_duration_min") > 0) & (col("trip_duration_min") <= 1440))

print("Bronze rows:", bronze.count())
print("Silver rows:", clean.count())
clean.select("trip_distance", "total_amount", "passenger_count", "trip_duration_min").show(5)

# Write the silver layer as Parquet
clean.write.mode("overwrite").parquet("data/silver/yellow_tripdata_2024-01")

spark.stop()