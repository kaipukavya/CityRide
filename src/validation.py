"""Pipeline validation and report generation."""

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import REPORTS_DIR


def validate_pipeline(
    input_count: int,
    quality_summary: dict,
    enriched: DataFrame,
    join_diagnostics: dict,
    aggregations: dict[str, DataFrame],
    saved_counts: dict,
) -> dict:
    """Validate counts, joins, aggregations and saved outputs."""
    aggregation_trip_totals = {
        name: df.count()
        for name, df in aggregations.items()
    }
    checks = {
        "input_equals_valid_plus_rejected": (
            quality_summary["valid_records"] + quality_summary["rejected_records"]
            == input_count
        ),
        "join_row_count_preserved": join_diagnostics["row_count_preserved"],
        "cleaned_rows_saved": saved_counts.get("cleaned_trips", {}).get("rows")
        == quality_summary["valid_records"],
        "aggregation_dataframes_created": all(
            aggregation_trip_totals.values()
        ),
    }
    report = {
        "quality_summary": quality_summary,
        "join_diagnostics": join_diagnostics,
        "aggregation_row_counts": aggregation_trip_totals,
        "saved_output_counts": saved_counts,
        "checks": checks,
        "all_checks_passed": all(checks.values()),
    }
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report_path = REPORTS_DIR / "validation_report.txt"
    report_path.write_text(
        "\n".join(f"{key}: {value}" for key, value in report.items()),
        encoding="utf-8",
    )
    return report

