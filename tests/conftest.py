import os
import sys
import pytest
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(scope="session")
def spark():
    spark_session = (
        SparkSession.builder
        .appName("Olist Unit Tests")
        .master("local[2]")
        .getOrCreate()
    )

    yield spark_session

    spark_session.stop()