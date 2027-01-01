from pathlib import Path
from datetime import datetime, timezone
import json
import math

import pyarrow.parquet as pq
from kafka import KafkaProducer

GRID_TOPIC = "grid-measurements"
# --------------------------------------------------
# Configuration
# --------------------------------------------------

PROJECT_DIR = Path(r"C:\Users\varun\electricity-project-monitoring")

PARQUET_FILE = PROJECT_DIR / "data" / "measurements.parquet"

TOPIC = GRID_TOPIC


# Incremental replay: 17 September 2013, 00:00-00:55 UTC
TARGET_LOCATION_ID = 0
TARGET_MEASUREMENT_TYPE = "pseudo_aggregate"
TARGET_WEATHER_LOCATION_ID = 1000000

TARGET_START = datetime(2013, 9, 17, 0, 0, 0, tzinfo=timezone.utc)
TARGET_END = datetime(2013, 9, 17, 1, 0, 0, tzinfo=timezone.utc)
BATCH_SIZE = 16


# --------------------------------------------------
# Initialize Kafka producer
# --------------------------------------------------

producer = KafkaProducer(
    bootstrap_servers=["localhost:9094"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
    request_timeout_ms=30000
)


# --------------------------------------------------
# Read Parquet and publish events
# --------------------------------------------------


def publish_grid_data():

    if not PARQUET_FILE.exists():
        raise FileNotFoundError(
            f"Parquet file not found: {PARQUET_FILE}"
        )

    parquet_file = pq.ParquetFile(PARQUET_FILE)

    print("Reading:", PARQUET_FILE)
    print("Total source rows:", parquet_file.metadata.num_rows)

    messages_sent = 0
    futures = []

    try:
        for batch in parquet_file.iter_batches(batch_size=BATCH_SIZE):

            rows = batch.to_pylist()

            for row in rows:

                # Select only our required electricity series
                if row["location_id"] != TARGET_LOCATION_ID:
                    continue

                if row["measurement_type"] != TARGET_MEASUREMENT_TYPE:
                    continue

                if row["weather_location_id"] != TARGET_WEATHER_LOCATION_ID:
                    continue

                values = row["values"]

                if values is None:
                    continue

                start_time = row["start_time"]
                interval = int(row["sample_interval_s"])

                # Calculate the required array indices
                start_index = int(
                    (TARGET_START.timestamp() - start_time) / interval
                )

                end_index = int(
                    (TARGET_END.timestamp() - start_time) / interval
                )

                selected_values = values[start_index:end_index]

                if len(selected_values) != 12:
                    raise ValueError(
        f"Expected 12 electricity values, got {len(selected_values)}"
    )
                print("Selected location:", row["location_name"])
                print("Selected measurements:", len(selected_values))

                for index, value in enumerate(selected_values):

                    if value is None:
                        continue

                    if not math.isfinite(float(value)):
                        continue

                    timestamp = start_time + (
                        start_index + index
                    ) * interval

                    event_timestamp = datetime.fromtimestamp(
                        timestamp,
                        tz=timezone.utc
                    ).isoformat().replace("+00:00", "Z")

                    event = {
                        "location_id": row["location_id"],
                        "location_name": row["location_name"],
                        "latitude": row["lat"],
                        "longitude": row["lon"],
                        "sensor_unit": row["sensor_unit"],
                        "measurement_type": row["measurement_type"],
                        "weather_location_id": row["weather_location_id"],
                        "event_timestamp": event_timestamp,
                        "measurement_value": float(value),
                        "sample_interval_s": interval
                    }

                    future = producer.send(
                        TOPIC,
                        key=row["location_id"],
                        value=event
                    )

                    futures.append(future)
                    messages_sent += 1

                    if messages_sent % 250 == 0:
                        producer.flush()
                        print(
                            f"Messages published: {messages_sent}"
                        )

                # Only one matching source row is expected
                break

        producer.flush()

        # Confirm that all submitted messages were acknowledged
        for future in futures:
            future.get(timeout=30)

        print("\nGrid data publishing completed.")
        print("Total messages sent:", messages_sent)

        if messages_sent != 12:
            print(
        "WARNING: Expected 12 messages, "
        f"but published {messages_sent}."
    )

    finally:
        producer.close()


if __name__ == "__main__":
    publish_grid_data()
