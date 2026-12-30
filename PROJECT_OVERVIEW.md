# CityRide Project Overview

## Purpose

CityRide is a local, modular PySpark application for analyzing New York City yellow-taxi trip data for January 2025. It ingests trip records and a taxi-zone lookup, validates and transforms the records, enriches trips with pickup/drop-off borough and zone names, creates analytical summaries, and writes both processed data and reports.

The project demonstrates a practical distributed-data pipeline while keeping each responsibility separated into modules. It is also designed to run on a laptop with local Spark and to avoid collecting a full dataset into the driver process.

## Business questions

CityRide addresses questions such as:

- Which pickup zones and boroughs generate the most trips?
- At which hours and on which weekdays is demand highest?
- Which pickup/drop-off routes are most popular?
- What are average trip distance, duration, and fare by borough?
- How are trips distributed across payment types?
- Which zones rank highest within each borough?
- What quality problems exist in the source records?

## Technology stack

- Python
- Apache PySpark 3.5
- Parquet and CSV data formats
- pytest for unit testing
- Local Spark execution with a configurable number of workers

The pipeline expects Python 3.10 or newer and Java 8, 11, or 17. Spark setup contains Windows-specific logic for locating a supported Java 17 installation and for configuring Hadoop/`winutils` when a local helper is present.

## Input data

The pipeline expects two source files in `data/raw/`:

- `yellow_tripdata_2025-01.parquet` - NYC yellow-taxi trip records.
- `taxi_zone_lookup.csv` - taxi-zone metadata containing `LocationID`, `Borough`, and `Zone`.

The raw files are read only as inputs. The application does not modify or overwrite them.

## Pipeline architecture

`main.py` is the pipeline entry point. It initializes logging and Spark, runs the processing stages, writes outputs, verifies saved data, and generates a validation report.

The main processing flow is:

1. **Create SparkSession**  
   `src/spark_session.py` creates a local Spark session using the configured master, memory settings, shuffle partition count, and adaptive query execution.

2. **Load source data**  
   `src/ingestion.py` verifies that both input files exist, reads the taxi Parquet file, and reads the zone lookup CSV with headers and inferred schema.

3. **Optional development sampling**  
   `main.py` can apply `CITYRIDE_SAMPLE_FRACTION` to the trip DataFrame. Sampling does not alter the raw input and is intended for development; a fraction of `1.0` processes all records.

4. **Explore source data**  
   `src/exploration.py` prints schemas and samples and computes distributed null counts and source summaries. It avoids collecting the full dataset.

5. **Demonstrate RDD operations**  
   `src/rdd_operations.py` demonstrates mapping, filtering, flattening, counting, and taking on at most 20 records.

6. **Validate record quality**  
   `src/data_quality.py` separates valid and rejected records and reports quality metrics.

7. **Transform trips**  
   `src/transformations.py` adds normalized timestamps and derived fields including:
   - `pickup_date`
   - `pickup_hour`
   - `pickup_day`
   - `trip_duration_minutes`

8. **Enrich with taxi-zone metadata**  
   `src/zone_joins.py` performs left joins for both pickup and drop-off location IDs, adding borough and zone names while preserving row count.

9. **Create analytical DataFrames**  
   `src/aggregations.py` creates summaries for pickup demand, hourly demand, daily demand, popular routes, borough statistics, and payment types.

10. **Run Spark SQL analysis**  
    `src/spark_sql.py` registers the enriched trips as `taxi_trips` and runs named SQL queries for top zones, hourly demand, borough fares, popular routes, and payment types.

11. **Rank pickup zones**  
    `src/window_analysis.py` ranks zones by trip volume within each borough using a Spark window function.

12. **Export processed and analytical data**  
    `src/export_data.py` writes cleaned trips, rejected trips, analytical summaries, and zone rankings as Parquet. It also writes a 100-row sample as CSV and JSON.

13. **Verify persisted outputs**  
    `src/export_data.py` reloads saved Parquet outputs and records row and column counts.

14. **Validate and report**  
    `src/validation.py` checks count reconciliation, join preservation, saved cleaned rows, and analytical output creation, then writes `output/reports/validation_report.txt`.

## Data-quality rules

The quality stage rejects records that have one or more of these problems:

- Missing pickup timestamp
- Missing drop-off timestamp
- Drop-off timestamp earlier than pickup timestamp
- Non-positive trip distance
- Non-positive passenger count
- Negative fare amount
- Missing pickup location ID
- Missing drop-off location ID

Records with null optional fields are not rejected solely because those fields are null. Duplicate handling is reported in the quality summary, but duplicate records are not automatically removed from the valid/rejected split.

Rejected records retain their `__quality_reasons` values in `data/processed/rejected_trips/`, while valid records are written to `data/processed/cleaned_trips/`.

## Outputs

A successful run produces:

- `data/processed/cleaned_trips/` - validated, transformed, zone-enriched trip records.
- `data/processed/rejected_trips/` - records rejected by quality rules.
- `data/curated/pickup_demand/` - trip counts by pickup borough and zone.
- `data/curated/hourly_demand/` - trip counts by pickup hour.
- `data/curated/daily_demand/` - trip counts by pickup day.
- `data/curated/popular_routes/` - trip counts by pickup and drop-off borough/zone.
- `data/curated/borough_analysis/` - borough averages and totals.
- `data/curated/payment_analysis/` - trip counts by payment type.
- `data/curated/zone_ranking/` - pickup zones ranked within borough.
- `output/sample_data/cleaned_trips_csv/` - 100-row CSV sample.
- `output/sample_data/cleaned_trips_json/` - 100-row JSON sample.
- `output/reports/validation_report.txt` - pipeline validation details.
- `logs/cityride.log` - execution and error logs.

The analytical DataFrames are written as Spark/Parquet datasets rather than as a single flat report file.

## Configuration

Configuration is centralized in `src/config.py`. Important settings include:

- `CITYRIDE_SPARK_MASTER` - Spark master string; default is `local[4]`.
- `CITYRIDE_SPARK_DRIVER_MEMORY` - driver memory; default is `2g`.
- `CITYRIDE_SPARK_EXECUTOR_MEMORY` - executor memory; default is `2g`.
- `CITYRIDE_SAMPLE_FRACTION` - optional development sampling fraction in `(0, 1]`; default is `1.0`.

The Spark session also uses eight shuffle partitions and enables adaptive query execution.

## Running the project

Install dependencies:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Place the required input files in `data/raw/`, then run:

```powershell
python main.py
```

For development sampling:

```powershell
$env:CITYRIDE_SAMPLE_FRACTION="0.1"
python main.py
```

Remove the environment override or set it to `1.0` to process the complete dataset.

## Tests

Run the test suite with:

```powershell
pytest -q
```

The current unit tests cover:

- Quality-rule rejection and duplicate reporting
- Derived timestamp/date/hour/duration columns
- Core aggregation totals
- Zone enrichment and row-count preservation

Tests use a session-scoped local Spark fixture. Because Spark startup and distributed work can be involved, test execution may take longer than a normal small Python test suite.

## Design characteristics and limits

- The pipeline is modular and can be reused stage by stage.
- Local Spark is configured conservatively for laptop use.
- Full-dataset collection is avoided. RDD demonstration uses at most 20 records.
- Spark DataFrame and SQL APIs are used for distributed processing.
- Saved Parquet outputs are reloaded for basic persistence verification.
- The pipeline does not convert the full dataset to Pandas.
- Data-quality handling is rule-based and intentionally reports rejected records rather than discarding them silently.
- The project is currently configured for the January 2025 yellow-taxi dataset and local execution.
