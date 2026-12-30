# CityRide - Urban Taxi Trip Analytics

CityRide is a beginner-friendly, modular PySpark pipeline for analysing New York taxi trips locally on Windows. It uses the January 2025 NYC yellow-taxi Parquet dataset and the official taxi-zone lookup CSV.

## Business questions

- Which pickup zones and boroughs generate the most trips?
- Which hours and weekdays have the greatest demand?
- Which pickup/drop-off routes are most popular?
- What are average trip distance, duration and fare by borough?
- How do payment methods differ?
- Which zones rank highest within each borough?
- What data-quality issues exist in the source?

## Architecture

`main.py` orchestrates ingestion, exploration, RDD demonstration, data-quality checks, transformations, zone joins, DataFrame aggregations, Spark SQL, window ranking, export and validation. Each responsibility is isolated in `src/`.

## Setup on Windows

1. Install Python 3.10 or newer and Java 8/11/17.
2. Open PowerShell in this directory.
3. Create and activate a virtual environment:

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install -r requirements.txt
   ```

4. Create `data/raw/` and download these exact files:
   - `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet`
   - `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`

   Save them as `data/raw/yellow_tripdata_2025-01.parquet` and `data/raw/taxi_zone_lookup.csv`. Do not modify or overwrite raw files.

## Run

Run unit tests:

```powershell
pytest -q
```

Run the pipeline:

```powershell
python main.py
```

Set `CITYRIDE_SAMPLE_FRACTION` below `1.0` for development sampling, for example
`$env:CITYRIDE_SAMPLE_FRACTION="0.1"`. It never changes raw input. Full processing
is the default.

## Data-quality rules

Records are rejected for missing pickup/drop-off timestamps, drop-off before pickup, non-positive trip distance, non-positive passenger count, negative fare, or missing pickup/drop-off location IDs. Optional fields are not rejected merely because they are null. Duplicate handling is reported; rejected records are retained in `data/processed/rejected_trips/`.

## Outputs

- `data/processed/cleaned_trips/`
- `data/processed/rejected_trips/`
- `data/curated/` analytical Parquet outputs
- `output/sample_data/` CSV and JSON samples
- `output/reports/validation_report.txt`
- `logs/cityride.log`

## Limits

The laptop run uses local Spark with four workers and 2 GB driver/executor settings,
with adaptive query execution and eight shuffle partitions. Override these with
`CITYRIDE_SPARK_MASTER`, `CITYRIDE_SPARK_DRIVER_MEMORY`, and
`CITYRIDE_SPARK_EXECUTOR_MEMORY` when needed. Collect operations are limited to small samples. The pipeline does not convert the full dataset to Pandas.

