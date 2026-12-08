# Databricks notebook source
import sys
import os

from pathlib import Path

REPO_PATH = Path.cwd()

if not (REPO_PATH / "src").is_dir():
    REPO_PATH = REPO_PATH.parent

sys.path.insert(0, str(REPO_PATH))

from src.bronze import validate_row_count

# COMMAND ----------

import logging
import time
import uuid

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import *

LANDING_PATH = "/Volumes/workspace/bronze/olist_landing/"
BATCH_ID = "olist_historical_001"

DATASETS = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_translation": "product_category_name_translation.csv"
}

# COMMAND ----------

logger = logging.getLogger("olist_bronze")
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

def read_source_csv(table_name, filename):

    reader = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
    )

    if table_name == "order_reviews":
        reader = (
            reader
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
        )

    return reader.csv(LANDING_PATH + filename)

# COMMAND ----------

def ingest_bronze_dataset(table_name, filename):

    target_table = f"workspace.bronze.{table_name}"

    if spark.catalog.tableExists(target_table):
        logger.info(f"{table_name}: Table already exists")
        return "SKIPPED"

    df = read_source_csv(table_name, filename)

    bronze_df = (
        df
        .withColumn("source_file", F.lit(filename))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("batch_id", F.lit(BATCH_ID))
    )

    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    logger.info(f"{table_name}: Ingestion successful")

    return "SUCCESS"

# COMMAND ----------

def validate_bronze_dataset(table_name, filename):

    source_count = read_source_csv(
        table_name, filename
    ).count()

    bronze_count = spark.table(
        f"workspace.bronze.{table_name}"
    ).count()

    validate_row_count(source_count, bronze_count)

    logger.info(
        f"{table_name}: Validation passed | "
        f"Source={source_count} | Bronze={bronze_count}"
    )

    return source_count, bronze_count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.bronze.pipeline_audit (
# MAGIC     run_id STRING,
# MAGIC     batch_id STRING,
# MAGIC     table_name STRING,
# MAGIC     source_file STRING,
# MAGIC     ingestion_status STRING,
# MAGIC     validation_status STRING,
# MAGIC     source_count BIGINT,
# MAGIC     bronze_count BIGINT,
# MAGIC     duration_seconds DOUBLE,
# MAGIC     error_message STRING,
# MAGIC     audit_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

audit_schema = StructType([
    StructField("run_id", StringType()),
    StructField("batch_id", StringType()),
    StructField("table_name", StringType()),
    StructField("source_file", StringType()),
    StructField("ingestion_status", StringType()),
    StructField("validation_status", StringType()),
    StructField("source_count", LongType()),
    StructField("bronze_count", LongType()),
    StructField("duration_seconds", DoubleType()),
    StructField("error_message", StringType()),
    StructField("audit_timestamp", TimestampType())
])

# COMMAND ----------

def write_bronze_audit(audit_records):

    if not audit_records:
        return

    audit_df = spark.createDataFrame(
        audit_records,
        schema=audit_schema
    )

    audit_df.createOrReplaceTempView("audit_source")

    spark.sql("""
        MERGE INTO workspace.bronze.pipeline_audit AS target
        USING audit_source AS source

        ON target.run_id = source.run_id
        AND target.table_name = source.table_name

        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

def run_bronze_pipeline():

    run_id = str(uuid.uuid4())
    audit_records = []
    pipeline_start = time.perf_counter()

    failures = 0

    for table_name, filename in DATASETS.items():

        start = time.perf_counter()

        ingestion_status = "NOT_STARTED"
        validation_status = "NOT_STARTED"
        source_count = None
        bronze_count = None
        error_message = None

        try:
            logger.info(f"Processing {table_name}")

            ingestion_status = ingest_bronze_dataset(
                table_name, filename
            )

            source_count, bronze_count = validate_bronze_dataset(
                table_name, filename
            )

            validation_status = "PASSED"

        except Exception as e:

            failures += 1
            error_message = str(e)

            if ingestion_status == "NOT_STARTED":
                ingestion_status = "FAILED"
            else:
                validation_status = "FAILED"

            logger.error(f"{table_name}: {error_message}")

        finally:

            audit_records.append({
                "run_id": run_id,
                "batch_id": BATCH_ID,
                "table_name": table_name,
                "source_file": filename,
                "ingestion_status": ingestion_status,
                "validation_status": validation_status,
                "source_count": source_count,
                "bronze_count": bronze_count,
                "duration_seconds": round(
                    time.perf_counter() - start, 2
                ),
                "error_message": error_message,
                "audit_timestamp": datetime.now(timezone.utc)
            })

    write_bronze_audit(audit_records)

    logger.info(
        f"Pipeline completed | "
        f"Datasets={len(DATASETS)} | "
        f"Failures={failures} | "
        f"Duration={time.perf_counter() - pipeline_start:.2f}s"
    )

    if failures > 0:
        raise RuntimeError(
            f"Bronze pipeline completed with {failures} failures"
        )

# COMMAND ----------

run_bronze_pipeline()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN workspace.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.pipeline_audit
# MAGIC ORDER BY audit_timestamp DESC;