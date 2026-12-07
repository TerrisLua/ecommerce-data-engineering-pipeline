
from pathlib import Path
import logging
import os

import pandas as pd


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)


# Locate the source data
PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)

ORDERS_FILE = os.path.join(
    PROJECT_ROOT,
    "data",
    "raw",
    "olist_orders_dataset.csv"
)

def profile_orders():
    """Inspect the quality of the orders dataset."""

    logger.info("Starting orders data profiling")

    df = pd.read_csv(ORDERS_FILE)

    logger.info("Total rows: %s", len(df))
    logger.info("Total columns: %s", len(df.columns))

    logger.info(
        "Missing order IDs: %s",
        df["order_id"].isna().sum()
    )

    logger.info(
        "Duplicate order IDs: %s",
        df["order_id"].duplicated().sum()
    )

    logger.info(
        "Missing delivery dates: %s",
        df["order_delivered_customer_date"].isna().sum()
    )

    
    # Investigate missing delivery dates by order status
    missing_delivery = df[
        df["order_delivered_customer_date"].isna()
    ]

    missing_by_status = missing_delivery["order_status"].value_counts()

    logger.info(
        "Missing delivery dates by status:\n%s",
        missing_by_status.to_string()
    )

    # Identify delivered orders with missing delivery dates
    suspicious_orders = df.loc[
        (df["order_status"] == "delivered")
        & (df["order_delivered_customer_date"].isna()),
        [
            "order_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_carrier_date",
            "order_delivered_customer_date"
        ]
    ]

    logger.warning(
        "Delivered orders with missing delivery dates:\n%s",
        suspicious_orders.to_string(index=False)
    )

    delivered_total = (df["order_status"] == "delivered").sum()

    missing_delivered_total = len(suspicious_orders)

    missing_delivered_percentage = (
        missing_delivered_total / delivered_total * 100
    )

    logger.warning(
        "Delivered orders missing delivery dates: %s/%s (%.4f%%)",
        missing_delivered_total,
        delivered_total,
        missing_delivered_percentage
    )


    logger.info("Orders data profiling completed")


if __name__ == "__main__":
    profile_orders()
