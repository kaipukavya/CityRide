"""Central project configuration."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
CURATED_DIR = DATA_DIR / "curated"
CLEANED_TRIPS_DIR = PROCESSED_DIR / "cleaned_trips"
REJECTED_TRIPS_DIR = PROCESSED_DIR / "rejected_trips"
OUTPUT_DIR = PROJECT_ROOT / "output"
REPORTS_DIR = OUTPUT_DIR / "reports"
SAMPLE_DATA_DIR = OUTPUT_DIR / "sample_data"
LOG_DIR = PROJECT_ROOT / "logs"

TAXI_PARQUET_PATH = RAW_DIR / "yellow_tripdata_2025-01.parquet"
ZONE_CSV_PATH = RAW_DIR / "taxi_zone_lookup.csv"

SPARK_APP_NAME = "CityRideAnalytics"
SPARK_MASTER = os.getenv("CITYRIDE_SPARK_MASTER", "local[4]")

# Tune downwards if the host has limited memory.
SPARK_DRIVER_MEMORY = os.getenv("CITYRIDE_SPARK_DRIVER_MEMORY", "2g")
SPARK_EXECUTOR_MEMORY = os.getenv("CITYRIDE_SPARK_EXECUTOR_MEMORY", "2g")

def _load_sample_fraction() -> float:
    raw_value = os.getenv("CITYRIDE_SAMPLE_FRACTION", "1.0")
    try:
        fraction = float(raw_value)
    except ValueError as exc:
        raise ValueError(
            "CITYRIDE_SAMPLE_FRACTION must be a number in (0, 1]"
        ) from exc
    if not 0 < fraction <= 1:
        raise ValueError("CITYRIDE_SAMPLE_FRACTION must be in (0, 1]")
    return fraction


# Set CITYRIDE_SAMPLE_FRACTION to a value in (0,1) for development.
# A value of 1.0 processes the complete dataset.
SAMPLE_FRACTION = _load_sample_fraction()

CURATED_OUTPUTS = {
    "pickup_demand": CURATED_DIR / "pickup_demand",
    "hourly_demand": CURATED_DIR / "hourly_demand",
    "daily_demand": CURATED_DIR / "daily_demand",
    "popular_routes": CURATED_DIR / "popular_routes",
    "borough_analysis": CURATED_DIR / "borough_analysis",
    "payment_analysis": CURATED_DIR / "payment_analysis",
    "zone_ranking": CURATED_DIR / "zone_ranking",
}

