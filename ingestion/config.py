from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Local Apache Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]

# Kafka topics
GRID_TOPIC = "grid-measurements"
WEATHER_TOPIC = "weather-data"