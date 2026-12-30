import pytest

from src.spark_session import create_spark_session


@pytest.fixture(scope="session")
def spark():
    session = create_spark_session("CityRideTests")
    yield session
    session.stop()

