"""Business aggregations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def create_aggregations(trips: DataFrame) -> dict[str, DataFrame]:
    """Create named DataFrames for all required business summaries."""
    pickup_demand = (
        trips.groupBy("pickup_borough", "pickup_zone")
        .agg(F.count(F.lit(1)).alias("total_trips"))
        .orderBy(F.desc("total_trips"))
    )
    hourly_demand = (
        trips.groupBy("pickup_hour")
        .agg(F.count(F.lit(1)).alias("total_trips"))
        .orderBy("pickup_hour")
    )
    daily_demand = (
        trips.groupBy("pickup_day")
        .agg(F.count(F.lit(1)).alias("total_trips"))
        .orderBy("pickup_day")
    )
    popular_routes = (
        trips.groupBy("pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone")
        .agg(F.count(F.lit(1)).alias("total_trips"))
        .orderBy(F.desc("total_trips"))
    )
    borough_analysis = (
        trips.groupBy("pickup_borough")
        .agg(
            F.avg("trip_distance").alias("average_trip_distance"),
            F.avg("trip_duration_minutes").alias("average_trip_duration_minutes"),
            F.avg("total_amount").alias("average_total_fare"),
            F.count(F.lit(1)).alias("total_trips"),
        )
        .orderBy("pickup_borough")
    )
    payment_analysis = (
        trips.groupBy("payment_type")
        .agg(F.count(F.lit(1)).alias("total_trips"))
        .orderBy(F.desc("total_trips"))
    )
    return {
        "pickup_demand": pickup_demand,
        "hourly_demand": hourly_demand,
        "daily_demand": daily_demand,
        "popular_routes": popular_routes,
        "borough_analysis": borough_analysis,
        "payment_analysis": payment_analysis,
    }

