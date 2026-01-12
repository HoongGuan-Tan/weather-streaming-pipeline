import time
import json
import requests
import yaml
import os
from kafka import KafkaProducer

# --- Configuration Loader ---
def load_config():
    """Load configuration from the YAML file."""
    # We assume the script is run from the project root, so we look in 'config/'
    config_path = os.path.join(os.getcwd(), 'config', 'config.yaml')
    with open(config_path, 'r') as file:
        return yaml.safe_load(file)

# --- API Fetcher ---
def get_weather_data(api_url, api_key, city):
    """Fetch weather data from OpenWeatherMap API."""
    params = {
        'q': city,
        'appid': api_key,
        'units': 'metric' # Use Celsius
    }
    try:
        response = requests.get(api_url, params=params)
        if response.status_code == 200:
            return response.json()
        else:
            print(f"Failed to fetch data: {response.status_code} - {response.text}")
            return None
    except Exception as e:
        print(f"Error calling API: {e}")
        return None

# --- Main Execution ---
def run_producer():
    # 1. Load Config
    config = load_config()
    kafka_conf = config['kafka']
    api_conf = config['api']

    # 2. Initialize Kafka Producer
    # value_serializer ensures our data is converted to JSON bytes before sending
    producer = KafkaProducer(
        bootstrap_servers=kafka_conf['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"Started Producer. Sending weather data for {api_conf['city']} to topic '{kafka_conf['topic_name']}'...")

    # 3. Start Streaming Loop
    try:
        while True:
            # Fetch data
            weather_data = get_weather_data(api_conf['url'], api_conf['key'], api_conf['city'])
            
            if weather_data:
                # Add a timestamp so we know when we ingested it
                weather_data['ingestion_timestamp'] = time.time()
                
                # Send to Kafka
                producer.send(kafka_conf['topic_name'], value=weather_data)
                
                # Flush ensures the message is sent immediately (good for learning/debugging)
                producer.flush() 
                
                print(f"Sent data: {weather_data['weather'][0]['description']}, Temp: {weather_data['main']['temp']}°C")
            
            # Wait for 10 seconds before next fetch to avoid hitting API limits
            time.sleep(10)

    except KeyboardInterrupt:
        print("\nStopping producer...")
        producer.close()

if __name__ == "__main__":
    run_producer()