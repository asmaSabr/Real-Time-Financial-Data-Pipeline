from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Gold_to_MySQL") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("hdfs://namenode:9000/data/gold/financial_agg/")

df = df.withColumn("window_start", df["window"]["start"]) \
       .withColumn("window_end",   df["window"]["end"]) \
       .drop("window")

url = "jdbc:mysql://mysql_retail:3306/retail_db"
props = {
    "user":     "retail_user",
    "password": "retail_pass",
    "driver":   "com.mysql.cj.jdbc.Driver"
}

df.coalesce(1).write.jdbc(url=url, table="financial_gold", mode="overwrite", properties=props)
print(f"OK - {df.count()} lignes exportees vers MySQL")
spark.stop()