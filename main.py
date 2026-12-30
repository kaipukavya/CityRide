"""CityRide end-to-end pipeline entry point."""

from src.config import (
    CLEANED_TRIPS_DIR,
    CURATED_OUTPUTS,
    SAMPLE_FRACTION,
)
from src.aggregations import create_aggregations
from src.data_quality import validate_records
from src.export_data import export_outputs, verify_saved_parquet
from src.exploration import explore_source
from src.ingestion import load_datasets
from src.logger import configure_logging
from src.rdd_operations import demonstrate_rdd_operations
from src.spark_session import create_spark_session
from src.spark_sql import run_sql_analysis
from src.transformations import transform_trips
from src.validation import validate_pipeline
from src.window_analysis import rank_pickup_zones, top_five_zones_per_borough
from src.zone_joins import enrich_with_zones


def main() -> None:
    logger = configure_logging()
    spark = None
    try:
        logger.info("CityRide pipeline started")
        spark = create_spark_session()
        trips, zones = load_datasets(spark)
        if SAMPLE_FRACTION < 1.0:
            trips = trips.sample(withReplacement=False, fraction=SAMPLE_FRACTION)
            logger.info("Development sampling enabled: fraction=%s", SAMPLE_FRACTION)

        explore_source(trips, zones)
        demonstrate_rdd_operations(trips)
        valid_trips, rejected_trips, quality_summary = validate_records(trips)
        logger.info("Data-quality summary: %s", quality_summary)

        transformed = transform_trips(valid_trips)
        enriched, join_diagnostics = enrich_with_zones(transformed, zones)
        aggregations = create_aggregations(enriched)
        sql_results = run_sql_analysis(enriched)
        ranking = rank_pickup_zones(enriched)
        top_ranking = top_five_zones_per_borough(ranking)

        export_outputs(enriched, rejected_trips, aggregations, ranking)
        saved_counts = verify_saved_parquet(
            spark,
            CLEANED_TRIPS_DIR,
            CURATED_OUTPUTS,
        )
        report = validate_pipeline(
            quality_summary["total_input_records"],
            quality_summary,
            enriched,
            join_diagnostics,
            aggregations,
            saved_counts,
        )

        print("\nCityRide execution summary")
        print(f"Input records: {quality_summary['total_input_records']}")
        print(f"Valid records: {quality_summary['valid_records']}")
        print(f"Rejected records: {quality_summary['rejected_records']}")
        print(f"Join diagnostics: {join_diagnostics}")
        print(f"Validation passed: {report['all_checks_passed']}")
        print("SQL result names:", ", ".join(sql_results))
        print("Top zone ranking preview:")
        top_ranking.show(20, truncate=False)
        logger.info("CityRide pipeline completed")
    except Exception as exc:
        logger.exception("CityRide pipeline failed: %s", exc)
        raise
    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped")


if __name__ == "__main__":
    main()
