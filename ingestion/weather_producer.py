
from pathlib import Path
from datetime import datetime, timezone
import json
import math

import pyarrow.parquet as pq
from kafka import KafkaProducer

# --------------------------------------------------
# Configuration
# --------------------------------------------------

PROJECT_DIR = Path(r"C:\Users\varun\electricity-project-monitoring")
PARQUET_FILE = PROJECT_DIR / "data" / "weather.parquet"

TOPIC = "weather-data"
TARGET_LOCATION_ID = 1000000

TARGET_FEATURES = {
    "temperature_2m",
    "wind_speed_100m",
    "shortwave_radiation",
    "direct_normal_irradiance"
}

TARGET_START = datetime(2013, 9, 10, 0, 0, 0, tzinfo=timezone.utc)
TARGET_END = datetime(2013, 9, 17, 0, 0, 0, tzinfo=timezone.utc)

EXPECTED_OBSERVATIONS = 169

# --------------------------------------------------
# Kafka producer
# --------------------------------------------------

producer = KafkaProducer(
    bootstrap_servers=["localhost:9094"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
    request_timeout_ms=30000
)


def publish_weather_data():

    if not PARQUET_FILE.exists():
        raise FileNotFoundError(f"Parquet file not found: {PARQUET_FILE}")

    parquet_file = pq.ParquetFile(PARQUET_FILE)

    print("Reading:", PARQUET_FILE)
    print("Total source rows:", parquet_file.metadata.num_rows)

    messages_sent = 0
    features_published = set()

    try:
        for batch in parquet_file.iter_batches(batch_size=1):

            for row in batch.to_pylist():

                if row["weather_location_id"] != TARGET_LOCATION_ID:
                    continue

                feature_name = row["feature_name"]

                if feature_name not in TARGET_FEATURES:
                    continue

                if feature_name in features_published:
                    raise ValueError(
                        f"Duplicate source row for feature: {feature_name}"
                    )

                values = row["values"]

                if values is None:
                    continue

                start_time = row["start_time"]
                interval = int(row["sample_interval_s"])

                start_index = int(
                    (TARGET_START.timestamp() - start_time) / interval
                )
                end_index = int(
                    (TARGET_END.timestamp() - start_time) / interval
                )

                selected_values = values[start_index:end_index + 1]

                if len(selected_values) != EXPECTED_OBSERVATIONS:
                    raise ValueError(
                        f"{feature_name}: expected "
                        f"{EXPECTED_OBSERVATIONS} values, "
                        f"got {len(selected_values)}"
                    )

                feature_messages = 0

                for index, value in enumerate(selected_values):

                    if value is None or not math.isfinite(float(value)):
                        continue

                    timestamp = start_time + (
                        start_index + index
                    ) * interval

                    event_time = datetime.fromtimestamp(
                        timestamp, tz=timezone.utc
                    )

                    event = {
                        "weather_location_id": row["weather_location_id"],
                        "latitude": row["lat"],
                        "longitude": row["lon"],
                        "feature_name": feature_name,
                        "feature_unit": row["feature_unit"],
                        "event_timestamp": event_time.isoformat().replace(
                            "+00:00", "Z"
                        ),
                        "measurement_value": float(value),
                        "sample_interval_s": interval
                    }

                    message_key = (
                        f"{TARGET_LOCATION_ID}:{feature_name}"
                    )

                    producer.send(
                        TOPIC,
                        key=message_key,
                        value=event
                    )

                    messages_sent += 1
                    feature_messages += 1

                print(
                    f"{feature_name}: published "
                    f"{feature_messages} observations"
                )

                features_published.add(feature_name)

        missing_features = TARGET_FEATURES - features_published

        if missing_features:
            raise ValueError(
                f"Missing source features: {sorted(missing_features)}"
            )

        producer.flush()

        print("\nWeather publishing completed.")
        print("Features published:", len(features_published))
        print("Total messages published:", messages_sent)

        if messages_sent != len(TARGET_FEATURES) * EXPECTED_OBSERVATIONS:
            print(
                "WARNING: Expected 676 messages; "
                f"published {messages_sent}."
            )

    finally:
        producer.close()


if __name__ == "__main__":
    publish_weather_data()
