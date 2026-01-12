import os
import sys

# Add project root to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, min, max, count

def create_spark_session():
    return SparkSession.builder \
        .appName("WeatherLakeReader") \
        .master("local[*]") \
        .getOrCreate()

def analyze_data():
    spark = create_spark_session()
    
    # Path to your data
    data_path = os.path.join(os.getcwd(), "data", "output")
    
    # Check if data exists
    if not os.path.exists(data_path) or not os.listdir(data_path):
        print(f"No data found in {data_path}. Make sure the streamer has been running for at least 1 minute!")
        return

    # Read Parquet files
    print("Reading data from Data Lake...")
    df = spark.read.parquet(data_path)
    
    # 1. Show raw data (first 20 rows)
    print("\n--- Recent Weather Records ---")
    df.orderBy(df.timestamp.desc()).show(truncate=False)
    
    # 2. Run some Analytics
    print("\n--- Summary Statistics ---")
    df.groupBy("city").agg(
        count("*").alias("total_records"),
        avg("temperature").alias("avg_temp"),
        min("humidity").alias("min_humidity"),
        max("humidity").alias("max_humidity")
    ).show()

if __name__ == "__main__":
    analyze_data()