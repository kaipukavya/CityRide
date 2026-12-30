"""Source-data inspection that avoids collecting full datasets."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def explore_source(trips: DataFrame, zones: DataFrame) -> dict:
    """Print schemas, samples and distributed source-quality statistics."""
    print("Taxi schema:")
    trips.printSchema()
    print("Zone schema:")
    zones.printSchema()
    print("Taxi sample:")
    trips.show(5, truncate=False)
    print("Zone sample:")
    zones.show(5, truncate=False)

    important = [
        column
        for column in (
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "passenger_count",
            "trip_distance",
            "fare_amount",
        )
        if column in trips.columns
    ]
    null_counts = trips.select(
        *[F.count(F.when(F.col(column).isNull(), column)).alias(column) for column in important]
    ).first().asDict()
    total = trips.count()
    payment_types = (
        trips.select("payment_type").distinct().orderBy("payment_type")
        if "payment_type" in trips.columns
        else None
    )
    if payment_types is not None:
        print("Distinct payment types:")
        payment_types.show(20)
    location_ids = [
        column
        for column in ("PULocationID", "DOLocationID")
        if column in trips.columns
    ]
    if location_ids:
        trips.select(*location_ids).summary("count", "min", "max").show()
    summary = {
        "total_input_records": total,
        "null_counts": null_counts,
        "zone_lookup_records": zones.count(),
    }
    print("Source quality summary:", summary)
    return summary

