import pytest

from src.aggregations import create_aggregations


pytestmark = pytest.mark.usefixtures("spark")


def test_aggregation_totals(spark):
    df = spark.createDataFrame(
        [
            ("Manhattan", "Zone A", 0, 1, "Zone B", "Bronx", 2.0, 10.0, 20.0, 1),
            ("Manhattan", "Zone A", 1, 1, "Zone B", "Bronx", 4.0, 20.0, 40.0, 1),
        ],
        [
            "pickup_borough",
            "pickup_zone",
            "pickup_hour",
            "pickup_day",
            "dropoff_zone",
            "dropoff_borough",
            "trip_distance",
            "trip_duration_minutes",
            "total_amount",
            "payment_type",
        ],
    )
    results = create_aggregations(df)
    assert results["pickup_demand"].first()["total_trips"] == 2
    assert results["hourly_demand"].agg({"total_trips": "sum"}).first()[0] == 2
    assert results["payment_analysis"].first()["total_trips"] == 2

