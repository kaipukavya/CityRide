"""Derived trip transformations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_trips(trips: DataFrame) -> DataFrame:
    """Add date, hour, weekday and duration columns."""
    return (
        trips.withColumn("pickup_datetime", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime"))
        .withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_hour", F.hour("pickup_datetime"))
        .withColumn("pickup_day", F.dayofweek("pickup_datetime"))
        .withColumn(
            "trip_duration_minutes",
            (
                F.unix_timestamp("dropoff_datetime")
                - F.unix_timestamp("pickup_datetime")
            )
            / F.lit(60.0),
        )
    )

