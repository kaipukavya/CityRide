"""Data export and reload verification."""

from pathlib import Path

from pyspark.sql import DataFrame

from src.config import (
    CLEANED_TRIPS_DIR,
    CURATED_OUTPUTS,
    REJECTED_TRIPS_DIR,
    REPORTS_DIR,
    SAMPLE_DATA_DIR,
)


def _write_parquet(df: DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(path))


def export_outputs(
    cleaned: DataFrame,
    rejected: DataFrame,
    aggregations: dict[str, DataFrame],
    ranking: DataFrame,
) -> dict[str, Path]:
    """Write cleaned, rejected and analytical outputs as Parquet."""
    paths = {
        "cleaned_trips": CLEANED_TRIPS_DIR,
        "rejected_trips": REJECTED_TRIPS_DIR,
        **CURATED_OUTPUTS,
    }
    _write_parquet(cleaned, CLEANED_TRIPS_DIR)
    _write_parquet(rejected, REJECTED_TRIPS_DIR)
    for name, df in aggregations.items():
        _write_parquet(df, CURATED_OUTPUTS[name])
    _write_parquet(ranking, CURATED_OUTPUTS["zone_ranking"])

    sample = cleaned.limit(100)
    SAMPLE_DATA_DIR.mkdir(parents=True, exist_ok=True)
    sample.write.mode("overwrite").csv(
        str(SAMPLE_DATA_DIR / "cleaned_trips_csv"), header=True
    )
    sample.write.mode("overwrite").json(str(SAMPLE_DATA_DIR / "cleaned_trips_json"))
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    return paths


def verify_saved_parquet(
    spark,
    cleaned_path: Path,
    analytical_paths: dict[str, Path],
) -> dict:
    """Reload saved Parquet data and verify schemas and row counts."""
    cleaned = spark.read.parquet(str(cleaned_path))
    result = {
        "cleaned_trips": {
            "rows": cleaned.count(),
            "columns": len(cleaned.columns),
        }
    }
    for name, path in analytical_paths.items():
        df = spark.read.parquet(str(path))
        result[name] = {"rows": df.count(), "columns": len(df.columns)}
    return result

