from pyspark.sql import SparkSession
from pyspark.sql.functions import  col

spark = SparkSession.builder.appName("profile_bronze").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/bronze/yellow_tripdata_2024-01.parquet")

total = df.count()
print("Total trips:", total)

# Trips that make no physical sense — candidates to drop in silver
print("Zero/negative distance:", df.filter(col("trip_distance") <= 0).count())
print("Zero/negative total:   ", df.filter(col("total_amount") <= 0).count())
print("Zero passengers:       ", df.filter(col("passenger_count") == 0).count())

spark.stop()