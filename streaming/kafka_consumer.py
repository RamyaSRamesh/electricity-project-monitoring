import json
import threading
from collections import deque
from kafka import KafkaConsumer

# Store the latest incoming measurements
latest_measurements = deque(maxlen=3000)

consumer_status = {
    "connected": False,
    "messages_received": 0,
    "last_error": None
}

consumer_thread = None


def consume_kafka_messages():
    try:

        consumer = KafkaConsumer(
    "grid-measurements",
    bootstrap_servers=["kafka:19092"],
    auto_offset_reset="earliest",
   enable_auto_commit=False,
group_id="electricity-dashboard-docker-v3",
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

        consumer_status["connected"] = True
        consumer_status["last_error"] = None

        for message in consumer:
            measurement = message.value

            latest_measurements.append({
                **measurement,
                "received_at": message.timestamp
            })

            consumer_status["messages_received"] += 1

    except Exception as error:
        consumer_status["connected"] = False
        consumer_status["last_error"] = str(error)


def start_kafka_consumer():
    global consumer_thread

    if consumer_thread is None or not consumer_thread.is_alive():
        consumer_thread = threading.Thread(
            target=consume_kafka_messages,
            daemon=True
        )
        consumer_thread.start()


def get_latest_measurements():
    return list(latest_measurements)


def get_consumer_status():
    return consumer_status.copy()
