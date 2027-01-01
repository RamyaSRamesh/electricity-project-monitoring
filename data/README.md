# Local Data Files

The original Parquet datasets are excluded from GitHub because of their size.

Place the required files in this directory before running the historical Kafka replay producers:

- `measurements.parquet` — LianderPower electricity network measurement data.
- `weather.parquet` — historical weather observations used by the project.

The replay scripts in `ingestion/` read these local files and publish records to the Kafka topics `grid-measurements` and `weather-data`.

These datasets are not included in this repository. Obtain them from the project's original data sources and ensure you have permission to use and redistribute them.
