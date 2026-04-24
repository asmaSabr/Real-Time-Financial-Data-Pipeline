from pyspark.sql import SparkSession
from pyspark.sql.functions import to_json, struct
import requests, time, json

spark = SparkSession.builder \
    .appName("Binance_Producer") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]
KAFKA_BROKER = "kafka:9092"
TOPIC = "financial_data"

print("Producteur Binance demarre...")

while True:
    try:
        response = requests.get("https://api.binance.com/api/v3/ticker/24hr")
        all_tickers = response.json()

        filtered = [
            {
                "symbol":        t["symbol"],
                "price":         float(t["lastPrice"]),
                "volume":        float(t["volume"]),
                "price_change":  float(t["priceChange"]),
                "change_pct":    float(t["priceChangePercent"]),
                "high":          float(t["highPrice"]),
                "low":           float(t["lowPrice"]),
                "timestamp":     int(time.time() * 1000)
            }
            for t in all_tickers if t["symbol"] in SYMBOLS
        ]

        for record in filtered:
            df = spark.createDataFrame([record])
            df.select(to_json(struct("*")).alias("value")) \
              .write \
              .format("kafka") \
              .option("kafka.bootstrap.servers", KAFKA_BROKER) \
              .option("topic", TOPIC) \
              .save()
            print(f"Envoye : {record['symbol']} - Prix: {record['price']} - Change: {record['change_pct']}%")

        time.sleep(10)

    except Exception as e:
        print(f"Erreur : {e}")
        time.sleep(5)