from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

spark = SparkSession.builder \
    .appName("Binance_Consumer") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("symbol",       StringType(), True),
    StructField("price",        DoubleType(), True),
    StructField("volume",       DoubleType(), True),
    StructField("price_change", DoubleType(), True),
    StructField("change_pct",   DoubleType(), True),
    StructField("high",         DoubleType(), True),
    StructField("low",          DoubleType(), True),
    StructField("timestamp",    LongType(),   True)
])

df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "financial_data") \
    .option("startingOffsets", "latest") \
    .load()

df = df_raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

df = df.withColumn("event_time", (col("timestamp") / 1000).cast("timestamp"))

ts = str(int(time.time()))

# Bronze
df.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/data/bronze/financial/") \
    .option("checkpointLocation", "/tmp/ckpt_bronze_" + ts) \
    .trigger(processingTime="10 seconds") \
    .start()

# Silver
df_silver = df.filter(
    (col("price") > 0) & (col("volume") > 0)
)

df_silver.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/data/silver/financial/") \
    .option("checkpointLocation", "/tmp/ckpt_silver_" + ts) \
    .trigger(processingTime="10 seconds") \
    .start()

# Gold
df_gold = df_silver \
    .withWatermark("event_time", "1 minute") \
    .groupBy(window("event_time", "1 minute"), col("symbol")) \
    .agg(
        avg("price").alias("avg_price"),
        max("price").alias("max_price"),
        min("price").alias("min_price"),
        sum("volume").alias("total_volume"),
        avg("change_pct").alias("avg_change_pct"),
        count("*").alias("nb_records")
    )

df_gold.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/data/gold/financial_agg/") \
    .option("checkpointLocation", "/tmp/ckpt_gold_" + ts) \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start() \
    .awaitTermination()