from pyspark.sql import SparkSession

from pyspark.sql.functions import count, sum, avg, round, hour, col

spark = SparkSession.builder.appName("build-gold").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.parquet("data/silver/yellow_tripdata_2024-01")

# One row per payment type: volume, revenue, tipping behaviour
by_payment = silver.groupBy("payment_type").agg(
  count("*").alias("trips"),
  round(sum("total_amount"), 2).alias("total_revenue"),
  round(avg("tip_amount"), 2).alias("avg_tip"),
  round(avg("trip_duration_min"), 1).alias("avg_duration_min"),
).orderBy("payment_type")

by_payment.show()

by_payment.write.mode("overwrite").parquet("data/gold/trips_by_payment_type")

# Add hour-of-day (0-23) from the pickup timestamp, then aggregate by it
with_hour = silver.withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))

by_hour = with_hour.groupBy("pickup_hour").agg(
  count("*").alias("trips"),
  round(avg("trip_duration_min"), 1).alias("avg_duration_min"),
  round(avg("total_amount"), 2).alias("avg_total"),
).orderBy("pickup_hour")

by_hour.show(24)
by_hour.write.mode("overwrite").parquet("data/gold/trips_by_hour")

spark.stop()