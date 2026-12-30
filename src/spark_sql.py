"""Spark SQL analyses."""

from pyspark.sql import DataFrame, SparkSession


def run_sql_analysis(trips: DataFrame) -> dict[str, DataFrame]:
    """Register taxi_trips and run five named Spark SQL queries."""
    trips.createOrReplaceTempView("taxi_trips")
    spark: SparkSession = trips.sparkSession
    queries = {
        "top_pickup_zones": """
            SELECT pickup_zone, pickup_borough, COUNT(*) AS total_trips
            FROM taxi_trips
            GROUP BY pickup_borough, pickup_zone
            ORDER BY total_trips DESC
            LIMIT 10
        """,
        "hourly_demand": """
            SELECT pickup_hour, COUNT(*) AS total_trips
            FROM taxi_trips
            GROUP BY pickup_hour
            ORDER BY pickup_hour
        """,
        "average_fare_by_borough": """
            SELECT pickup_borough, AVG(total_amount) AS average_total_fare
            FROM taxi_trips
            GROUP BY pickup_borough
            ORDER BY pickup_borough
        """,
        "popular_routes": """
            SELECT pickup_zone, dropoff_zone, COUNT(*) AS total_trips
            FROM taxi_trips
            GROUP BY pickup_zone, dropoff_zone
            ORDER BY total_trips DESC
            LIMIT 10
        """,
        "trips_by_payment_type": """
            SELECT payment_type, COUNT(*) AS total_trips
            FROM taxi_trips
            GROUP BY payment_type
            ORDER BY total_trips DESC
        """,
    }
    return {name: spark.sql(query) for name, query in queries.items()}

