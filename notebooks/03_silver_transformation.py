# Databricks notebook source
import logging
import time
import uuid

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import *

logger = logging.getLogger("olist_silver")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    handler = logging.StreamHandler()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    handler.setFormatter(formatter)
    logger.addHandler(handler)

# COMMAND ----------

def transform_customers(df):

    return (
        df
        .withColumn(
            "customer_id",
            F.lower(F.trim("customer_id"))
        )
        .withColumn(
            "customer_unique_id",
            F.lower(F.trim("customer_unique_id"))
        )
        .withColumn(
            "customer_zip_code_prefix",
            F.trim("customer_zip_code_prefix")
        )
        .withColumn(
            "customer_city",
            F.lower(F.trim("customer_city"))
        )
        .withColumn(
            "customer_state",
            F.upper(F.trim("customer_state"))
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )
    )

# COMMAND ----------

def transform_orders(df):

    timestamp_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    df = (
        df
        .withColumn("order_id", F.lower(F.trim("order_id")))
        .withColumn("customer_id", F.lower(F.trim("customer_id")))
        .withColumn("order_status", F.lower(F.trim("order_status")))
    )

    for column in timestamp_columns:
        df = df.withColumn(column, F.to_timestamp(column))

    df = (
        df
        .withColumn(
            "dq_missing_delivery_date",
            (F.col("order_status") == "delivered") &
            F.col("order_delivered_customer_date").isNull()
        )
        .withColumn(
            "dq_delivery_before_carrier",
            F.coalesce(
                F.col("order_delivered_customer_date") <
                F.col("order_delivered_carrier_date"),
                F.lit(False)
            )
        )
        .withColumn(
            "dq_carrier_before_purchase",
            F.coalesce(
                F.col("order_delivered_carrier_date") <
                F.col("order_purchase_timestamp"),
                F.lit(False)
            )
        )
        .withColumn(
            "dq_carrier_before_approval",
            F.coalesce(
                F.col("order_delivered_carrier_date") <
                F.col("order_approved_at"),
                F.lit(False)
            )
        )
        .withColumn(
            "dq_delivery_before_approval",
            F.coalesce(
                F.col("order_delivered_customer_date") <
                F.col("order_approved_at"),
                F.lit(False)
            )
        )
    )

    dq_columns = [
        "dq_missing_delivery_date",
        "dq_delivery_before_carrier",
        "dq_carrier_before_purchase",
        "dq_carrier_before_approval",
        "dq_delivery_before_approval"
    ]

    issue_count = F.lit(0)

    for column in dq_columns:
        issue_count = issue_count + F.col(column).cast("int")

    return (
        df
        .withColumn("dq_issue_count", issue_count)
        .withColumn("dq_has_issue", F.col("dq_issue_count") > 0)
        .withColumn("silver_processed_at", F.current_timestamp())
    )

# COMMAND ----------

def transform_products(df):

    translation_df = (
        spark.table(
            "workspace.bronze.product_category_translation"
        )
        .select(
            F.lower(
                F.trim("product_category_name")
            ).alias("product_category_name"),
            F.trim(
                "product_category_name_english"
            ).alias("product_category_name_english")
        )
    )

    df = (
        df
        .select(
            "product_id",
            "product_category_name",
            "source_file",
            "ingestion_timestamp",
            "batch_id"
        )
        .withColumn(
            "product_id",
            F.lower(F.trim("product_id"))
        )
        .withColumn(
            "product_category_name",
            F.lower(F.trim("product_category_name"))
        )
        .join(
            translation_df,
            on="product_category_name",
            how="left"
        )
        .withColumn(
            "dq_missing_category",
            F.col("product_category_name").isNull() |
            (F.col("product_category_name") == "")
        )
        .withColumn(
            "dq_missing_translation",
            ~F.col("dq_missing_category") &
            (
                F.col("product_category_name_english").isNull() |
                (F.col("product_category_name_english") == "")
            )
        )
        .withColumn(
            "dq_has_issue",
            F.col("dq_missing_category") |
            F.col("dq_missing_translation")
        )
        .withColumn(
            "dq_issue_count",
            F.col("dq_missing_category").cast("int") +
            F.col("dq_missing_translation").cast("int")
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )
    )

    return df

# COMMAND ----------

def transform_order_items(df):

    return (
        df
        .withColumn("order_id", F.lower(F.trim("order_id")))
        .withColumn("product_id", F.lower(F.trim("product_id")))
        .withColumn("seller_id", F.lower(F.trim("seller_id")))
        .withColumn("order_item_id", F.col("order_item_id").cast("int"))
        .withColumn("price", F.col("price").cast("decimal(10,2)"))
        .withColumn(
            "freight_value",
            F.col("freight_value").cast("decimal(10,2)")
        )
        .withColumn(
            "shipping_limit_date",
            F.to_timestamp("shipping_limit_date")
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )
    )

# COMMAND ----------

def validate_row_count(bronze_count, silver_count):

    if bronze_count != silver_count:
        raise ValueError(
            f"Row count mismatch: "
            f"Bronze={bronze_count}, Silver={silver_count}"
        )


def validate_unique(df, columns):

    duplicates = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:
        raise ValueError(f"Duplicate keys: {columns}")


def validate_not_null(df, columns):

    condition = F.lit(False)

    for column in columns:
        condition = condition | F.col(column).isNull()

    if df.filter(condition).count() > 0:
        raise ValueError(f"Missing mandatory values: {columns}")


def validate_not_empty(df, columns):

    condition = F.lit(False)

    for column in columns:
        condition = condition | (
            F.trim(F.col(column)) == ""
        )

    if df.filter(condition).count() > 0:
        raise ValueError(f"Empty mandatory values: {columns}")


def validate_id_format(df, columns):

    condition = F.lit(False)

    for column in columns:
        condition = condition | (
            ~F.col(column).rlike("^[a-f0-9]{32}$")
        )

    if df.filter(condition).count() > 0:
        raise ValueError(f"Invalid ID format: {columns}")


def validate_relationship(df, reference_table, column):

    reference_df = (
        spark.table(reference_table)
        .select(column)
        .distinct()
    )

    missing_count = (
        df.join(
            reference_df,
            on=column,
            how="left_anti"
        )
        .count()
    )

    if missing_count > 0:
        raise ValueError(
            f"Invalid relationship: {reference_table}.{column}"
        )

# COMMAND ----------

def validate_customers(df):

    required_columns = [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ]

    validate_unique(df, ["customer_id"])
    validate_not_null(df, required_columns)
    validate_not_empty(df, required_columns)

    validate_id_format(
        df,
        ["customer_id", "customer_unique_id"]
    )

    valid_states = [
        "AC", "AL", "AP", "AM", "BA", "CE", "DF",
        "ES", "GO", "MA", "MT", "MS", "MG", "PA",
        "PB", "PR", "PE", "PI", "RJ", "RN", "RS",
        "RO", "RR", "SC", "SP", "SE", "TO"
    ]

    invalid_states = df.filter(
        ~F.col("customer_state").isin(valid_states)
    ).count()

    if invalid_states > 0:
        raise ValueError("Invalid customer states")

    invalid_zip = df.filter(
        ~F.col("customer_zip_code_prefix").rlike("^[0-9]{5}$")
    ).count()

    if invalid_zip > 0:
        raise ValueError("Invalid postal codes")

# COMMAND ----------

def validate_orders(df):

    validate_unique(df, ["order_id"])

    validate_not_null(df, [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp"
    ])

    validate_id_format(df, ["order_id", "customer_id"])

    valid_statuses = [
        "delivered",
        "shipped",
        "canceled",
        "unavailable",
        "invoiced",
        "processing",
        "created",
        "approved"
    ]

    invalid_status = df.filter(
        ~F.col("order_status").isin(valid_statuses)
    ).count()

    if invalid_status > 0:
        raise ValueError("Invalid order status")

    validate_relationship(
        df,
        "workspace.silver.customers",
        "customer_id"
    )

    invalid_dq = df.filter(
        ~F.col("dq_has_issue").eqNullSafe(
            F.col("dq_issue_count") > 0
        )
    ).count()

    if invalid_dq > 0:
        raise ValueError("Inconsistent order DQ flags")

# COMMAND ----------

def validate_products(df):

    validate_unique(df, ["product_id"])
    validate_not_null(df, ["product_id"])
    validate_id_format(df, ["product_id"])

    expected_count = (
        F.col("dq_missing_category").cast("int") +
        F.col("dq_missing_translation").cast("int")
    )

    invalid_count = df.filter(
        ~F.col("dq_issue_count").eqNullSafe(expected_count)
    ).count()

    if invalid_count > 0:
        raise ValueError("Incorrect product DQ issue count")

    invalid_dq = df.filter(
        ~F.col("dq_has_issue").eqNullSafe(
            F.col("dq_issue_count") > 0
        )
    ).count()

    if invalid_dq > 0:
        raise ValueError("Inconsistent product DQ flags")

# COMMAND ----------

def validate_order_items(df):

    validate_unique(df, ["order_id", "order_item_id"])

    validate_not_null(df, [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value",
        "shipping_limit_date"
    ])

    validate_id_format(
        df,
        ["order_id", "product_id", "seller_id"]
    )

    invalid_values = df.filter(
        (F.col("price") < 0) |
        (F.col("freight_value") < 0) |
        (F.col("order_item_id") <= 0)
    ).count()

    if invalid_values > 0:
        raise ValueError("Invalid order item values")

    validate_relationship(
        df,
        "workspace.silver.orders",
        "order_id"
    )

    validate_relationship(
        df,
        "workspace.silver.products",
        "product_id"
    )

    validate_relationship(
        df,
        "workspace.bronze.sellers",
        "seller_id"
    )

    orders_df = (
        spark.table("workspace.silver.orders")
        .select("order_id", "order_purchase_timestamp")
    )

    invalid_shipping = (
        df.join(orders_df, on="order_id", how="inner")
        .filter(
            F.col("shipping_limit_date") <
            F.col("order_purchase_timestamp")
        )
        .count()
    )

    if invalid_shipping > 0:
        raise ValueError("Shipping deadline before purchase")

# COMMAND ----------

def write_silver_table(df, table_name):

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(
            f"workspace.silver.{table_name}"
        )
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.silver.pipeline_audit (
# MAGIC     run_id STRING,
# MAGIC     table_name STRING,
# MAGIC     processing_status STRING,
# MAGIC     bronze_count BIGINT,
# MAGIC     silver_count BIGINT,
# MAGIC     dq_affected_count BIGINT,
# MAGIC     duration_seconds DOUBLE,
# MAGIC     error_message STRING,
# MAGIC     audit_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

silver_audit_schema = StructType([
    StructField("run_id", StringType()),
    StructField("table_name", StringType()),
    StructField("processing_status", StringType()),
    StructField("bronze_count", LongType()),
    StructField("silver_count", LongType()),
    StructField("dq_affected_count", LongType()),
    StructField("duration_seconds", DoubleType()),
    StructField("error_message", StringType()),
    StructField("audit_timestamp", TimestampType())
])


def write_silver_audit(audit_records):

    if not audit_records:
        return

    audit_df = spark.createDataFrame(
        audit_records,
        schema=silver_audit_schema
    )

    audit_df.createOrReplaceTempView("silver_audit_source")

    spark.sql("""
        MERGE INTO workspace.silver.pipeline_audit AS target
        USING silver_audit_source AS source

        ON target.run_id = source.run_id
        AND target.table_name = source.table_name

        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

def process_silver_dataset(
    table_name,
    transform_func,
    validate_func,
    run_id,
    audit_records
):

    start = time.perf_counter()

    processing_status = "NOT_STARTED"
    bronze_count = None
    silver_count = None
    dq_affected_count = None
    error_message = None

    try:

        logger.info(f"Processing {table_name}")

        bronze_df = spark.table(
            f"workspace.bronze.{table_name}"
        )

        bronze_count = bronze_df.count()

        silver_df = transform_func(bronze_df)

        silver_count = silver_df.count()

        validate_row_count(bronze_count, silver_count)

        validate_func(silver_df)

        if "dq_has_issue" in silver_df.columns:

            dq_affected_count = (
                silver_df
                .filter(F.col("dq_has_issue"))
                .count()
            )

        write_silver_table(silver_df, table_name)

        processing_status = "SUCCESS"

        logger.info(
            f"{table_name}: SUCCESS | "
            f"Bronze={bronze_count} | "
            f"Silver={silver_count} | "
            f"DQ affected={dq_affected_count}"
        )

    except Exception as e:

        processing_status = "FAILED"
        error_message = str(e)

        logger.error(f"{table_name}: {error_message}")

        raise

    finally:

        audit_records.append({
            "run_id": run_id,
            "table_name": table_name,
            "processing_status": processing_status,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "dq_affected_count": dq_affected_count,
            "duration_seconds": round(
                time.perf_counter() - start, 2
            ),
            "error_message": error_message,
            "audit_timestamp": datetime.now(timezone.utc)
        })

# COMMAND ----------

silver_datasets = [
    (
        "customers",
        transform_customers,
        validate_customers
    ),
    (
        "orders",
        transform_orders,
        validate_orders
    ),
    (
        "products",
        transform_products,
        validate_products
    ),
    (
        "order_items",
        transform_order_items,
        validate_order_items
    )
]

# COMMAND ----------

def run_silver_pipeline():

    run_id = str(uuid.uuid4())
    audit_records = []
    start = time.perf_counter()

    try:

        for table_name, transform_func, validate_func in silver_datasets:

            process_silver_dataset(
                table_name,
                transform_func,
                validate_func,
                run_id,
                audit_records
            )

        logger.info("Silver pipeline completed successfully")

    finally:

        write_silver_audit(audit_records)

        logger.info(
            f"Silver pipeline duration: "
            f"{time.perf_counter() - start:.2f}s"
        )

# COMMAND ----------

run_silver_pipeline()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN workspace.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.silver.pipeline_audit
# MAGIC ORDER BY audit_timestamp DESC;

# COMMAND ----------



# COMMAND ----------

