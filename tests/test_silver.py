import pytest
from src.silver import (
    standardise_customer_id,
    flag_missing_delivery_date,
    flag_delivery_before_carrier
)
from pyspark.sql import functions as F

@pytest.mark.parametrize("input_id, expected", [
    ("ABC123", "abc123"),
    ("  ABC123  ", "abc123"),
    ("abc123", "abc123"),
    (None, None),
    ("   ", "")
])
def test_standardise_customer_id(spark, input_id, expected):

    df = spark.createDataFrame(
        [(input_id,)],
        "customer_id STRING"
    )

    result = standardise_customer_id(df)

    actual = result.first()["customer_id"]

    assert actual == expected


@pytest.mark.parametrize("status, delivery_date, expected", [
    ("delivered", "2026-01-01", False),
    ("delivered", None, True),
    ("canceled", None, False),
    ("shipped", None, False),
    ("processing", None, False)
])
def test_flag_missing_delivery_date(
    spark, status, delivery_date, expected
):
    df = spark.createDataFrame(
        [(status, delivery_date)],
        "order_status STRING, order_delivered_customer_date STRING"
    )

    result = flag_missing_delivery_date(df)

    actual = result.first()["dq_missing_delivery_date"]

    assert actual == expected


@pytest.mark.parametrize("delivery_date, carrier_date, expected", [
    ("2026-01-05", "2026-01-03", False),
    ("2026-01-02", "2026-01-03", True),
    ("2026-01-03", "2026-01-03", False),
    (None, "2026-01-03", False),
    ("2026-01-05", None, False),
    (None, None, False)
])
def test_flag_delivery_before_carrier(
    spark, delivery_date, carrier_date, expected
):
    df = spark.createDataFrame(
        [(delivery_date, carrier_date)],
        """
        order_delivered_customer_date STRING,
        order_delivered_carrier_date STRING
        """
    )

    df = (
        df.withColumn(
            "order_delivered_customer_date",
            F.to_timestamp("order_delivered_customer_date")
        )
        .withColumn(
            "order_delivered_carrier_date",
            F.to_timestamp("order_delivered_carrier_date")
        )
    )

    result = flag_delivery_before_carrier(df)

    actual = result.first()["dq_delivery_before_carrier"]

    assert actual == expected