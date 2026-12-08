from pyspark.sql import SparkSession
  from pyspark.sql.functions import col, min, max, avg

  spark = SparkSession.builder.appName("profile-silver").master("local[*]").getOrCreate()
  spark.sparkContext.setLogLevel("ERROR")

  df = spark.read.parquet("data/silver/yellow_tripdata_2024-01")

  df.agg(
      min("trip_duration_min").alias("min_dur"),
      max("trip_duration_min").alias("max_dur"),
      avg("trip_duration_min").alias("avg_dur"),
  ).show()

  print("Negative duration:", df.filter(col("trip_duration_min") < 0).count())
  print("Over 24h (1440 min):", df.filter(col("trip_duration_min") > 1440).count())

  spark.stop()