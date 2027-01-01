
import pandas as pd

from streaming.kafka_consumer import get_latest_measurements
from streaming.weather_consumer import get_latest_weather


FEATURE_COLUMNS = [
    "demand_lag_1h",
    "demand_lag_24h",
    "demand_lag_168h",
    "temperature_2m",
    "wind_speed_100m",
    "shortwave_radiation",
    "direct_normal_irradiance",
    "hour_of_day",
    "day_of_week",
    "month"
]


def build_live_features():

    electricity_records = get_latest_measurements()
    weather_records = get_latest_weather()

    if not electricity_records:
        return None, "No electricity measurements received."

    if not weather_records:
        return None, "No weather observations received."

    electricity = pd.DataFrame(electricity_records)
    weather = pd.DataFrame(weather_records)

    electricity["event_timestamp"] = pd.to_datetime(
        electricity["event_timestamp"], utc=True, errors="coerce"
    )

    weather["event_timestamp"] = pd.to_datetime(
        weather["event_timestamp"], utc=True, errors="coerce"
    )

    electricity = electricity.dropna(
        subset=["event_timestamp", "measurement_value"]
    )

    weather = weather.dropna(
        subset=["event_timestamp", "measurement_value"]
    )

    electricity = electricity[
        electricity["location_id"] == 0
    ].drop_duplicates(
        subset=["location_id", "event_timestamp"]
    )

    if electricity.empty:
        return None, "No measurements found for location 0."

    weather_location_id = electricity.iloc[-1]["weather_location_id"]

    weather = weather[
        weather["weather_location_id"] == weather_location_id
    ].drop_duplicates(
        subset=[
            "weather_location_id",
            "feature_name",
            "event_timestamp"
        ]
    )

    electricity["hour"] = electricity["event_timestamp"].dt.floor("h")

    hourly_electricity = (
        electricity.groupby("hour")["measurement_value"]
        .mean()
        .sort_index()
        .rename("demand")
    )

    latest_event = electricity["event_timestamp"].max()
    latest_hour = latest_event.floor("h")

    if latest_event.minute < 55:
        latest_hour -= pd.Timedelta(hours=1)

    hourly_electricity = hourly_electricity[
        hourly_electricity.index <= latest_hour
    ]

    weather["hour"] = weather["event_timestamp"].dt.floor("h")

    hourly_weather = weather.pivot_table(
        index="hour",
        columns="feature_name",
        values="measurement_value",
        aggfunc="mean"
    )

    required_weather = [
        "temperature_2m",
        "wind_speed_100m",
        "shortwave_radiation",
        "direct_normal_irradiance"
    ]

    missing_weather = [
        column for column in required_weather
        if column not in hourly_weather.columns
    ]

    if missing_weather:
        return None, f"Missing weather features: {missing_weather}"

    combined = pd.concat(
        [hourly_electricity, hourly_weather[required_weather]],
        axis=1
    ).sort_index()

    combined = combined[combined.index <= latest_hour]

    expected_hours = pd.date_range(
        end=latest_hour,
        periods=169,
        freq="h"
    )

    recent = combined.reindex(expected_hours)

    if recent.isna().any().any():
        missing = recent[recent.isna().any(axis=1)]

        return None, {
            "message": "Insufficient consecutive electricity or weather history.",
            "missing_hours": [str(hour) for hour in missing.index],
            "available_hours": int(combined["demand"].notna().sum()),
            "required_hours": 169
        }

    current = recent.iloc[-1]
    current_hour = recent.index[-1]

    features = pd.DataFrame([{
        "demand_lag_1h": recent["demand"].iloc[-2],
        "demand_lag_24h": recent["demand"].iloc[-25],
        "demand_lag_168h": recent["demand"].iloc[-169],
        "temperature_2m": current["temperature_2m"],
        "wind_speed_100m": current["wind_speed_100m"],
        "shortwave_radiation": current["shortwave_radiation"],
        "direct_normal_irradiance": current["direct_normal_irradiance"],
        "hour_of_day": current_hour.hour,
        "day_of_week": ((current_hour.weekday() + 1) % 7) + 1,
        "month": current_hour.month
    }])

    return features[FEATURE_COLUMNS], {
        "location_id": 0,
        "last_completed_hour": current_hour.isoformat(),
        "forecast_target_hour": (
            current_hour + pd.Timedelta(hours=1)
        ).isoformat()
    }
