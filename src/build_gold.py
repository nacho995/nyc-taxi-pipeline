from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum, avg, round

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

spark.stop()