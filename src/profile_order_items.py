import os
import logging
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)

ITEMS_FILE = os.path.join(
    PROJECT_ROOT, "data", "raw", "olist_order_items_dataset.csv"
)

ORDERS_FILE = os.path.join(
    PROJECT_ROOT, "data", "raw", "olist_orders_dataset.csv"
)


def profile_order_items():
    logger.info("Starting order items profiling")

    df = pd.read_csv(ITEMS_FILE)

    logger.info("Total rows: %s", len(df))
    logger.info("Total columns: %s", len(df.columns))

    logger.info(
        "Unique orders: %s",
        df["order_id"].nunique()
    )

    logger.info(
        "Missing order IDs: %s",
        df["order_id"].isna().sum()
    )

    logger.info(
    "Missing values by column:\n%s",
    df.isna().sum().to_string()
    )

    logger.info(
        "Duplicate order-item pairs: %s",
        df.duplicated(
            subset=["order_id", "order_item_id"]
        ).sum()
    )

    logger.info("Order items profiling completed")

    # Load order IDs from the orders dataset
    orders_df = pd.read_csv(
    ORDERS_FILE,
    usecols=["order_id", "order_status"]
    )

    # Find order items without a matching order
    orphan_items = ~df["order_id"].isin(orders_df["order_id"])

    logger.info(
        "Order items without matching orders: %s",
        orphan_items.sum()
    )

    # Find orders without any matching order items
    # Boolean value False/True
    orders_without_items = ~orders_df["order_id"].isin(df["order_id"])

    logger.info(
        "Orders without matching items: %s",
        orders_without_items.sum()
    )

    # Investigate orders without matching items
    missing_items_by_status = orders_df.loc[
        orders_without_items,
        "order_status"
    ].value_counts()

    logger.info(
        "Orders without items by status:\n%s",
        missing_items_by_status.to_string()
    )


if __name__ == "__main__":
    profile_order_items()