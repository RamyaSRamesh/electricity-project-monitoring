
import json
import threading
from collections import deque
from kafka import KafkaConsumer

# Retain all four weather features
latest_weather = deque(maxlen=2000)

weather_status = {
    "connected": False,
    "messages_received": 0,
    "last_error": None
}

weather_thread = None


def consume_weather_messages():
    try:
        consumer = KafkaConsumer(
            "weather-data",
            bootstrap_servers=["kafka:19092"],
            auto_offset_reset="earliest",
            enable_auto_commit=False,
group_id="electricity-weather-dashboard-docker-v3",
            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            )
        )

        weather_status["connected"] = True
        weather_status["last_error"] = None

        for message in consumer:
            weather = message.value

            latest_weather.append({
                **weather,
                "received_at": message.timestamp
            })

            weather_status["messages_received"] += 1

    except Exception as error:
        weather_status["connected"] = False
        weather_status["last_error"] = str(error)


def start_weather_consumer():
    global weather_thread

    if weather_thread is None or not weather_thread.is_alive():
        weather_thread = threading.Thread(
            target=consume_weather_messages,
            daemon=True
        )
        weather_thread.start()


def get_latest_weather():
    return list(latest_weather)


def get_weather_status():
    return weather_status.copy()
