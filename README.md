# Real-Time Weather Data Pipeline 🌦️

A hands on project building a robust data engineering pipeline that ingests, processes, and stores real-time weather data using Apache Kafka, PySpark, and Parquet.

## 🏗️ Architecture
1.  **Ingestion:** Python Producer fetches data from OpenWeatherMap API.
2.  **Streaming:** Apache Kafka acts as the message broker.
3.  **Processing:** PySpark Structured Streaming processes JSON data in real-time.
4.  **Storage:** Data is written to a local Data Lake (Parquet format).
5.  **Analytics:** Batch analysis scripts query the historical data.

## 🛠️ Tech Stack
* **Language:** Python 3.11
* **Streaming:** Apache Kafka & Zookeeper
* **Processing:** Apache Spark (PySpark)
* **Format:** Parquet
* **OS:** Windows 11 (with Hadoop Winutils)

## 🚀 How to Run
1.  **Install Requirements:** `pip install -r requirements.txt`
2.  **Start Zookeeper & Kafka:**
    ```bash
    bin/windows/zookeeper-server-start.bat config/zookeeper.properties
    bin/windows/kafka-server-start.bat config/server.properties
    ```
3.  **Setup Config:** Rename `config/config.example.yaml` to `config.yaml` and add your API Key.
4.  **Start Producer:** `python src/producers/weather_producer.py`
5.  **Start Streamer:** `python src/streamers/weather_streamer.py`
