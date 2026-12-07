from pyspark.sql import functions as F


def standardise_customer_id(df):
    return df.withColumn(
        "customer_id",
        F.lower(F.trim(F.col("customer_id")))
    )

def flag_missing_delivery_date(df):
    return df.withColumn(
        "dq_missing_delivery_date",
        (F.col("order_status") == "delivered") &
        F.col("order_delivered_customer_date").isNull()
    )


def flag_delivery_before_carrier(df):
    return df.withColumn(
        "dq_delivery_before_carrier",
        F.coalesce(
            F.col("order_delivered_customer_date") <
            F.col("order_delivered_carrier_date"),
            F.lit(False)
        )
    )