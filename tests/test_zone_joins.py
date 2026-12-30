import pytest

from src.zone_joins import enrich_with_zones


pytestmark = pytest.mark.usefixtures("spark")


def test_zone_join_preserves_rows_and_enriches_both_sides(spark):
    trips = spark.createDataFrame(
        [(1, 2)],
        ["PULocationID", "DOLocationID"],
    )
    zones = spark.createDataFrame(
        [(1, "Manhattan", "Pickup"), (2, "Queens", "Dropoff")],
        ["LocationID", "Borough", "Zone"],
    )
    result, diagnostics = enrich_with_zones(trips, zones)
    row = result.first()
    assert row.pickup_borough == "Manhattan"
    assert row.dropoff_borough == "Queens"
    assert diagnostics["input_rows"] == diagnostics["output_rows"] == 1
