"""Taxi-zone enrichment."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def enrich_with_zones(trips: DataFrame, zones: DataFrame) -> tuple[DataFrame, dict]:
    """Join zone names and boroughs for pickup and drop-off IDs."""
    pickup_zones = zones.select(
        F.col("LocationID").alias("pickup_location_id"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
    )
    dropoff_zones = zones.select(
        F.col("LocationID").alias("dropoff_location_id"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
    )
    enriched = (
        trips.join(pickup_zones, trips["PULocationID"] == pickup_zones["pickup_location_id"], "left")
        .drop("pickup_location_id")
        .join(dropoff_zones, trips["DOLocationID"] == dropoff_zones["dropoff_location_id"], "left")
        .drop("dropoff_location_id")
    )
    input_count = trips.count()
    output_count = enriched.count()
    unmatched_pickup = enriched.filter(F.col("pickup_zone").isNull()).count()
    unmatched_dropoff = enriched.filter(F.col("dropoff_zone").isNull()).count()
    diagnostics = {
        "input_rows": input_count,
        "output_rows": output_count,
        "row_count_preserved": input_count == output_count,
        "unmatched_pickup_zone_ids": unmatched_pickup,
        "unmatched_dropoff_zone_ids": unmatched_dropoff,
    }
    return enriched, diagnostics

