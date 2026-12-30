"""Window-function zone ranking."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def rank_pickup_zones(trips: DataFrame) -> DataFrame:
    """Rank pickup zones by trip volume within each borough."""
    zone_counts = (
        trips.groupBy("pickup_borough", "pickup_zone")
        .agg(F.count(F.lit(1)).alias("total_trips"))
    )
    window = Window.partitionBy("pickup_borough").orderBy(F.desc("total_trips"))
    return zone_counts.withColumn("zone_rank", F.row_number().over(window))


def top_five_zones_per_borough(ranking: DataFrame) -> DataFrame:
    """Return the five busiest zones in every borough."""
    return ranking.filter(F.col("zone_rank") <= 5).orderBy(
        "pickup_borough", "zone_rank"
    )

