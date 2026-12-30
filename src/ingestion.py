"""Input ingestion."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.config import TAXI_PARQUET_PATH, ZONE_CSV_PATH


def _require_file(path: Path) -> None:
    if not path.is_file():
        raise FileNotFoundError(
            f"Required input file not found: {path}. "
            "Download it into data/raw/ without modifying the source file."
        )


def load_datasets(
    spark: SparkSession,
    taxi_path: Path = TAXI_PARQUET_PATH,
    zone_path: Path = ZONE_CSV_PATH,
) -> tuple[DataFrame, DataFrame]:
    """Load the taxi Parquet and taxi-zone CSV datasets."""
    _require_file(taxi_path)
    _require_file(zone_path)
    trips = spark.read.parquet(str(taxi_path))
    zones = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(zone_path))
    )
    return trips, zones

