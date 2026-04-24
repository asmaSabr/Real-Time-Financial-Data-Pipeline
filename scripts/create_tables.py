from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Create_Tables") \
    .config("spark.sql.catalogImplementation", "in-memory") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("hdfs://namenode:9000/data/gold/financial_agg/")
df.createOrReplaceTempView("financial_gold")

spark.sql("SELECT * FROM financial_gold LIMIT 5").show()
print("OK")
spark.stop()