from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("explore_bronze").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/bronze/yellow_tripdata_2024-01.parquet")

df.printSchema()
print("Rows:", df.count())
df.show(5)

spark.stop()