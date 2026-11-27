import os
# stream_processor.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, TimestampType
import requests

def get_sentiment_label(text: str) -> str:
    if not text:
        return 'neutral'
    try:
        response = requests.post("http://127.0.0.1:8000/analyze", json={"text": text})
        if response.status_code == 200:
            return response.json().get('label', 'neutral').lower()
        return 'neutral'
    except requests.exceptions.RequestException:
        return 'neutral'

spark = SparkSession.builder \
    .appName("RealTimeSentimentAnalysis") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.1") \
    .config("spark.streaming.backpressure.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

sentiment_udf = udf(get_sentiment_label, StringType())

news_schema = StructType([
    StructField("uuid", StringType()),
    StructField("title", StringType()),
    StructField("snippet", StringType()),
    StructField("url", StringType()),
    StructField("published_on", StringType()),
    StructField("entities", ArrayType(StructType([
        StructField("symbol", StringType())
    ])))
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "raw-news-articles") \
    .option("startingOffsets", "latest") \
    .load()

news_df = kafka_df.select(from_json(col("value").cast("string"), news_schema).alias("data")).select("data.*")

# Correctly cast 'published_on' and rename it to 'published_at'
processed_df = news_df.withColumn("symbol", col("entities")[0]["symbol"]) \
                        .withColumn("published_at", col("published_on").cast(TimestampType())) \
                        .select("published_at", "symbol", "title")

enriched_df = processed_df.withColumn("sentiment", sentiment_udf(col("title")))

def write_batch_to_postgres(df, epoch_id):
    print(f"--- Writing news batch {epoch_id} to PostgreSQL ---")
    df.write \
      .format("jdbc") \
      .option("url", "jdbc:postgresql://localhost:5432/stock_data") \
      .option("dbtable", "news_sentiment") \
      .option("user", "sparkuser") \
      .option("password", os.getenv("POSTGRES_PASSWORD", "change_me")) \
      .option("driver", "org.postgresql.Driver") \
      .mode("append") \
      .save()
    print("--- News batch write complete ---")

query = enriched_df.writeStream \
    .foreachBatch(write_batch_to_postgres) \
    .outputMode("update") \
    .trigger(processingTime='30 seconds') \
    .start()

print("Spark Sentiment Processor started. Writing data to PostgreSQL...")
query.awaitTermination()