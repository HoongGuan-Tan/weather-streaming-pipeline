import logging
import sys
import os
import yaml

# Add the project root to path so we can import from config if needed
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, ArrayType, LongType

# --- Configuration ---
# Hardcoding these for the Spark job to keep it self-contained for now,
# but normally we would load from config.yaml
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "weather_raw"

# --- Schema Definition ---
# This matches the JSON structure from OpenWeatherMap
schema = StructType([
    StructField("name", StringType(), True),
    StructField("dt", LongType(), True), # API Timestamp
    StructField("ingestion_timestamp", DoubleType(), True), # Our Producer Timestamp
    StructField("main", StructType([
        StructField("temp", DoubleType(), True),
        StructField("humidity", IntegerType(), True)
    ])),
    StructField("weather", ArrayType(StructType([
        StructField("description", StringType(), True)
    ])))
])

def create_spark_session():
    """
    Creates a Spark Session with the Kafka dependency loaded.
    """
    return SparkSession.builder \
        .appName("WeatherStreamingApp") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

def run_stream():
    spark = create_spark_session()
    
    # Define paths (using absolute paths to avoid Windows confusion)
    base_dir = os.getcwd()
    data_dir = os.path.join(base_dir, "data", "output")
    checkpoint_dir = os.path.join(base_dir, "data", "checkpoints")

    # 1. Read Stream from Kafka
    print("Reading stream from Kafka...")
    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # 2. Parse the JSON
    json_df = raw_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )

    # 3. Flatten the Data
    flat_df = json_df.select(
        col("data.name").alias("city"),
        col("data.main.temp").alias("temperature"),
        col("data.main.humidity").alias("humidity"),
        col("data.weather")[0]["description"].alias("weather_desc"),
        col("data.ingestion_timestamp").alias("timestamp")
    )

    # 4. Write to Parquet (Storage)
    print(f"Writing data to {data_dir}...")
    query = flat_df.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", data_dir) \
        .option("checkpointLocation", checkpoint_dir) \
        .trigger(processingTime="1 minute") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    # Setup logging to see Spark errors clearly
    logging.basicConfig(level=logging.INFO)
    run_stream()