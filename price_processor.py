import os
# price_processor.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, FloatType, LongType, TimestampType

# --- Spark Setup ---
spark = SparkSession.builder \
    .appName("RealTimePriceProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# --- Define Schema for Incoming Price Data ---
price_schema = StructType([
    StructField("symbol", StringType()),
    StructField("price", FloatType()),
    StructField("timestamp", LongType())
])

# --- Read Stream from Kafka ---
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "live-stock-prices") \
    .option("startingOffsets", "latest") \
    .load()

# --- Process the Stream ---
price_df = kafka_df.select(from_json(col("value").cast("string"), price_schema).alias("data")).select("data.*")

# --- THIS IS THE FIX ---
# Convert Unix timestamp and select ONLY the columns we need, dropping the old one.
processed_df = price_df.withColumn("price_at", col("timestamp").cast(TimestampType())) \
                       .select("symbol", "price", "price_at")
# -----------------------

def write_prices_to_postgres(df, epoch_id):
    print(f"--- Writing price batch {epoch_id} to PostgreSQL ---")
    df.write \
      .format("jdbc") \
      .option("url", "jdbc:postgresql://localhost:5432/stock_data") \
      .option("dbtable", "stock_prices") \
      .option("user", "sparkuser") \
      .option("password", os.getenv("POSTGRES_PASSWORD", "change_me")) \
      .option("driver", "org.postgresql.Driver") \
      .mode("append") \
      .save()
    print("--- Price batch write complete ---")

query = processed_df.writeStream \
    .foreachBatch(write_prices_to_postgres) \
    .outputMode("update") \
    .trigger(processingTime='30 seconds') \
    .start()

print("Spark Price Processor started. Writing data to PostgreSQL...")
query.awaitTermination()