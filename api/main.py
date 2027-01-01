
import os
import pandas as pd

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.ml.regression import GBTRegressionModel
from pyspark.ml.feature import VectorAssembler

from streaming.kafka_consumer import (
    start_kafka_consumer,
    get_latest_measurements,
    get_consumer_status
)

from streaming.weather_consumer import (
    start_weather_consumer,
    get_latest_weather,
    get_weather_status
)

from streaming.live_forecast import build_live_features


# --------------------------------------------------
# 1. Spark configuration and model loading
# --------------------------------------------------

MODEL_DIR = "/app/models"

spark = (
    SparkSession.builder
    .appName("ElectricityDemandPredictionAPI")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

model = GBTRegressionModel.load(
    f"{MODEL_DIR}/location_normalized_gbt_compatible"
)

location_encoder = PipelineModel.load(
    f"{MODEL_DIR}/location_encoder"
)

baseline_rows = (
    spark.read.parquet(f"{MODEL_DIR}/location_baselines")
    .collect()
)

location_baselines = {
    int(row["location_id"]): float(row["location_baseline"])
    for row in baseline_rows
}

GLOBAL_BASELINE = 87.07263493954106

feature_columns = [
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

assembler = VectorAssembler(
    inputCols=feature_columns + ["location_ohe"],
    outputCol="features_with_location",
    handleInvalid="error"
)


# --------------------------------------------------
# 2. FastAPI application
# --------------------------------------------------

app = FastAPI(
    title="Electricity Demand Prediction API",
    description="Next-hour electricity forecasting using a location-normalised Spark GBT model",
    version="2.0.0"
)


# --------------------------------------------------
# 3. Prediction input validation
# --------------------------------------------------

class PredictionInput(BaseModel):

    location_id: int

    demand_lag_1h: float
    demand_lag_24h: float
    demand_lag_168h: float

    temperature_2m: float
    wind_speed_100m: float
    shortwave_radiation: float
    direct_normal_irradiance: float

    hour_of_day: int = Field(ge=0, le=23)
    day_of_week: int = Field(ge=1, le=7)
    month: int = Field(ge=1, le=12)


# --------------------------------------------------
# 4. Shared prediction function
# --------------------------------------------------

def predict_demand(features, location_id):

    if isinstance(features, pd.DataFrame):
        records = features.to_dict(orient="records")
    else:
        records = features

    if len(records) != 1:
        raise ValueError("Exactly one prediction record is required.")

    record = records[0].copy()

    record["location_id_str"] = str(location_id)

    input_spark_df = spark.createDataFrame([record])

    encoded_df = location_encoder.transform(input_spark_df)

    assembled_df = assembler.transform(encoded_df)

    prediction_row = (
        model.transform(assembled_df)
        .select("predicted_deviation")
        .first()
    )

    predicted_deviation = float(
        prediction_row["predicted_deviation"]
    )

    baseline = location_baselines.get(
        int(location_id),
        GLOBAL_BASELINE
    )

    final_prediction = predicted_deviation + baseline

    return {
        "predicted_next_hour": float(final_prediction),
        "predicted_deviation": predicted_deviation,
        "location_baseline": float(baseline)
    }


# --------------------------------------------------
# 5. Home and health endpoints
# --------------------------------------------------

@app.get("/")
def home():

    return {
        "message": "Electricity Prediction API is running",
        "model": "Location-Normalised Spark GBT",
        "status": "success"
    }


@app.get("/health")
def health():

    return {
        "status": "healthy",
        "model_loaded": model is not None,
        "encoder_loaded": location_encoder is not None,
        "baseline_locations": len(location_baselines)
    }


# --------------------------------------------------
# 6. Manual prediction endpoint
# --------------------------------------------------

@app.post("/predict")
def predict(data: PredictionInput):

    try:

        features = pd.DataFrame([{
            column: getattr(data, column)
            for column in feature_columns
        }])

        result = predict_demand(
            features,
            data.location_id
        )

        return {
            **result,
            "model": "Location-Normalised Spark GBT",
            "forecast_horizon": "1 hour"
        }

    except Exception as error:

        raise HTTPException(
            status_code=500,
            detail=str(error)
        )


# --------------------------------------------------
# 7. Kafka startup
# --------------------------------------------------

@app.on_event("startup")
def start_live_kafka():

    start_kafka_consumer()
    start_weather_consumer()


# --------------------------------------------------
# 8. Electricity and weather status
# --------------------------------------------------

@app.get("/live/status")
def live_status():

    return get_consumer_status()


@app.get("/live/measurements")
def live_measurements():

    measurements = get_latest_measurements()

    return {
        "count": len(measurements),
        "measurements": measurements
    }


@app.get("/live/weather/status")
def live_weather_status():

    return get_weather_status()


@app.get("/live/weather")
def live_weather():

    observations = get_latest_weather()

    return {
        "count": len(observations),
        "weather": observations
    }


# --------------------------------------------------
# 9. Live feature endpoint
# --------------------------------------------------

@app.get("/live/features")
def live_features():

    features, details = build_live_features()

    if features is None:

        return {
            "ready": False,
            "message": details
        }

    return {
        "ready": True,
        "features": features.to_dict(orient="records")[0],
        "details": details
    }


# --------------------------------------------------
# 10. Live prediction endpoint
# --------------------------------------------------

@app.get("/live/predict")
def live_predict():

    try:

        features, details = build_live_features()

        if features is None:

            return {
                "ready": False,
                "message": details
            }

        result = predict_demand(
            features,
            details["location_id"]
        )

        return {
            "ready": True,
            **result,
            "forecast_target_hour": details["forecast_target_hour"],
            "last_completed_hour": details["last_completed_hour"],
            "model": "Location-Normalised Spark GBT",
            "forecast_horizon": "1 hour",
            "sensor_unit": "P"
        }

    except Exception as error:

        raise HTTPException(
            status_code=500,
            detail=str(error)
        )


# --------------------------------------------------
# 11. Latest electricity measurement
# --------------------------------------------------

@app.get("/live/latest-measurement")
def latest_measurement():

    measurements = get_latest_measurements()

    if not measurements:

        return {
            "ready": False,
            "message": "No electricity measurements received."
        }

    latest = max(
        measurements,
        key=lambda x: x["event_timestamp"]
    )

    return {
        "ready": True,
        "location_name": latest.get("location_name"),
        "measurement_value": latest.get("measurement_value"),
        "sensor_unit": latest.get("sensor_unit"),
        "event_timestamp": latest.get("event_timestamp")
    }


# --------------------------------------------------
# 12. Latest weather observation
# --------------------------------------------------

@app.get("/live/latest-weather")
def latest_weather():

    observations = get_latest_weather()

    if not observations:

        return {
            "ready": False,
            "message": "No weather observations received."
        }

    latest = max(
        observations,
        key=lambda x: x["event_timestamp"]
    )

    return {
        "ready": True,
        "feature_name": latest.get("feature_name"),
        "measurement_value": latest.get("measurement_value"),
        "feature_unit": latest.get("feature_unit"),
        "event_timestamp": latest.get("event_timestamp")
    }
