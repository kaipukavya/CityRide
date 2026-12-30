from datetime import datetime

import pytest
from pyspark.sql import Row

from src.data_quality import validate_records


pytestmark = pytest.mark.usefixtures("spark")


def test_invalid_records_are_separated(spark):
    rows = [
        Row(
            tpep_pickup_datetime=datetime(2025, 1, 1, 10),
            tpep_dropoff_datetime=datetime(2025, 1, 1, 11),
            PULocationID=1,
            DOLocationID=2,
            trip_distance=3.0,
            passenger_count=1,
            fare_amount=10.0,
        ),
        Row(
            tpep_pickup_datetime=datetime(2025, 1, 1, 12),
            tpep_dropoff_datetime=datetime(2025, 1, 1, 11),
            PULocationID=1,
            DOLocationID=2,
            trip_distance=0.0,
            passenger_count=0,
            fare_amount=-1.0,
        ),
        Row(
            tpep_pickup_datetime=datetime(2025, 1, 1, 10),
            tpep_dropoff_datetime=datetime(2025, 1, 1, 11),
            PULocationID=1,
            DOLocationID=2,
            trip_distance=3.0,
            passenger_count=1,
            fare_amount=10.0,
        ),
    ]
    valid, rejected, summary = validate_records(spark.createDataFrame(rows))
    assert valid.count() == 2
    assert rejected.count() == 1
    assert summary["rejected_records"] == 1
    assert summary["duplicate_records"] == 1

