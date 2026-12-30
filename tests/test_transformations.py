from datetime import datetime

import pytest
from pyspark.sql import Row

from src.transformations import transform_trips


pytestmark = pytest.mark.usefixtures("spark")


def test_trip_duration_and_derived_columns(spark):
    df = spark.createDataFrame(
        [
            Row(
                tpep_pickup_datetime=datetime(2025, 1, 1, 10, 15),
                tpep_dropoff_datetime=datetime(2025, 1, 1, 11, 15),
            )
        ]
    )
    result = transform_trips(df).first()
    assert result.trip_duration_minutes == 60.0
    assert result.pickup_hour == 10
    assert result.pickup_date.isoformat() == "2025-01-01"

