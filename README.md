:::writing{variant="document" id="63821"}
# Real-Time Electricity Network Demand Monitoring and Prediction

A university project demonstrating electricity network demand monitoring and next-hour prediction using **Apache Kafka, Apache Spark ML, FastAPI, Streamlit and Docker Compose**.

> **Demonstration note:** The current deployment uses historical electricity and weather observations replayed through Kafka. It demonstrates a streaming pipeline and next-hour prediction; it does not represent current live grid demand.

## Architecture

```text
Historical Electricity Data ─┐
                              ├── Kafka Producers
Historical Weather Data ─────┘
                                      |
                         Apache Kafka Topics
                         - grid-measurements
                         - weather-data
                                      |
                              Kafka Consumers
                                      |
                         FastAPI Prediction API
                                      |
                     Spark ML Location-Normalised GBT
                                      |
                           Streamlit Dashboard
```

The application runs as three Docker Compose services:

- **Kafka:** Receives electricity and weather messages.
- **API:** Consumes messages, builds prediction features and serves model predictions.
- **Dashboard:** Displays measurements, stream status and next-hour forecasts.

## Technology Stack

- Apache Kafka 4.4.0
- Apache Spark ML 4.2.0
- Python 3.12
- FastAPI
- Streamlit
- Pandas and NumPy
- Docker and Docker Compose

## Model

The primary prediction model is a location-normalised Gradient-Boosted Tree (GBT) regression model trained using historical electricity and weather data.

The model uses:
- Electricity demand lags (1, 24 and 168 hours)
- Temperature
- Wind speed
- Solar radiation features
- Hour of day, day of week and month
- Location encoding

The deployed model, location encoder and location baselines are included in the `models/` directory.

The primary model achieved the following historical test metrics:

| Metric | Result |
|---|---:|
| MAE | 146.073448 |
| RMSE | 5154.171035 |
| R² | 0.103031 |

Metric units follow the source measurement scale, which is not specified here.

## Prerequisites

- Docker Desktop with Docker Compose support
- Git
- Historical Parquet files if you want to run the replay producers

## Run with Docker Compose

Clone the repository:

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd electricity-project-monitoring
```

Create your local environment file:

**Windows PowerShell**
```powershell
Copy-Item .env.example .env
```

**Linux/macOS**
```bash
cp .env.example .env
```

Build and start the services:

```bash
docker compose up -d --build
```

Check service status:

```bash
docker compose ps
```

## Application URLs

| Component | URL |
|---|---|
| Streamlit Dashboard | http://localhost:8502 |
| FastAPI | http://localhost:8001 |
| API Health | http://localhost:8001/health |
| API Documentation | http://localhost:8001/docs |

The Kafka broker is exposed on host port `9094` by default.

Ports can be changed in your local `.env` file.

## Historical Data

The original Parquet datasets are not included in this repository.

To run the historical Kafka replay producers, place the required files in `data/`:

- `measurements.parquet`
- `weather.parquet`

See `data/README.md` for details.

The producer scripts are located in `ingestion/`. They publish historical observations to the Kafka topics:

- `grid-measurements`
- `weather-data`

The Docker Compose application can be started without the Parquet files, but historical replay requires them.

## API Endpoints

| Endpoint | Purpose |
|---|---|
| `/health` | API and model health |
| `/live/status` | Electricity Kafka consumer status |
| `/live/weather/status` | Weather Kafka consumer status |
| `/live/latest-measurement` | Latest electricity measurement |
| `/live/latest-weather` | Latest weather observation |
| `/live/measurements` | Received electricity measurements |
| `/live/predict` | Next-hour prediction |

## Project Structure

```text
electricity-project-monitoring/
├── api/
│   └── main.py
├── ingestion/
│   ├── config.py
│   ├── grid_producer.py
│   └── weather_producer.py
├── streaming/
│   ├── kafka_consumer.py
│   ├── weather_consumer.py
│   └── live_forecast.py
├── models/
│   ├── location_normalized_gbt_compatible/
│   ├── location_encoder/
│   └── location_baselines/
├── data/
│   └── README.md
├── dashboard.py
├── Dockerfile
├── Dockerfile.dashboard
├── docker-compose.yml
├── requirements-docker.txt
├── requirements-dashboard.txt
├── .dockerignore
├── .gitignore
└── .env.example
```

## Limitations

- The current Kafka demonstration uses historical replay rather than a live electricity network feed.
- The model was trained on historical network-level aggregated measurements.
- The source measurement scale is not specified; predictions should not be interpreted as a particular physical unit.
- Locations without a trained location baseline use a global baseline fallback.
- The local Kafka deployment is a single-broker demonstration, not a highly available production cluster.
- Model performance depends on the historical data and feature availability.

## Stopping the Application

Stop the services while retaining their persistent Kafka volume:

```bash
docker compose down
```

To restart:

```bash
docker compose up -d
```

**Do not use `docker compose down -v` if you want to preserve the Kafka data volume.**

## Project Purpose

This project demonstrates an end-to-end data engineering and machine learning pipeline for electricity network demand monitoring and prediction, combining historical data processing, streaming ingestion, model serving and dashboard visualisation.
:::