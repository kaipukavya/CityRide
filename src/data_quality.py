"""Data-quality validation and rejection separation."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REQUIRED_TRIP_COLUMNS = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
}


def validate_records(trips: DataFrame) -> tuple[DataFrame, DataFrame, dict]:
    """Apply validation rules and return valid, rejected and summary DataFrames."""
    missing = REQUIRED_TRIP_COLUMNS - set(trips.columns)
    if missing:
        raise ValueError(f"Taxi dataset is missing required columns: {sorted(missing)}")

    duplicate_count = trips.count() - trips.dropDuplicates().count()
    conditions = []
    reason_columns = []
    rules = {
        "missing_pickup_timestamp": F.col("tpep_pickup_datetime").isNull(),
        "missing_dropoff_timestamp": F.col("tpep_dropoff_datetime").isNull(),
        "dropoff_before_pickup": (
            F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime")
        ),
        "invalid_trip_distance": (
            F.col("trip_distance").isNotNull()
            & (F.col("trip_distance") <= 0)
        ),
        "invalid_passenger_count": (
            F.col("passenger_count").isNotNull()
            & (F.col("passenger_count") <= 0)
        ),
        "invalid_fare_amount": (
            F.col("fare_amount").isNotNull()
            & (F.col("fare_amount") < 0)
        ),
        "missing_pickup_location": F.col("PULocationID").isNull(),
        "missing_dropoff_location": F.col("DOLocationID").isNull(),
    }
    for name, condition in rules.items():
        conditions.append(condition)
        reason_columns.append(F.when(condition, name))

    with_flags = trips.withColumn(
        "__quality_reasons",
        F.array_compact(F.array(*reason_columns)),
    ).withColumn(
        "__is_valid",
        ~F.greatest(*[F.coalesce(condition.cast("int"), F.lit(0)) for condition in conditions]).cast("boolean"),
    )
    valid = with_flags.filter(F.col("__is_valid")).drop("__quality_reasons", "__is_valid")
    rejected = with_flags.filter(~F.col("__is_valid"))
    total = trips.count()
    valid_count = valid.count()
    rejected_count = rejected.count()
    summary = {
        "total_input_records": total,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "duplicate_records": duplicate_count,
    }
    return valid, rejected, summary

