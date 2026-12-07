import os
import logging
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)

# Locate project root
PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)

# Define source files
ORDERS_FILE = os.path.join(
    PROJECT_ROOT, "data", "raw", "olist_orders_dataset.csv"
)

CUSTOMERS_FILE = os.path.join(
    PROJECT_ROOT, "data", "raw", "olist_customers_dataset.csv"
)


def check_customer_relationship():

    logger.info("Starting customer relationship validation")

    # Load only the columns required for validation
    orders_df = pd.read_csv(
        ORDERS_FILE,
        usecols=["order_id", "customer_id"]
    )

    customers_df = pd.read_csv(
        CUSTOMERS_FILE,
        usecols=["customer_id"]
    )

    # Check orders referencing nonexistent customers
    orders_without_customers = ~orders_df["customer_id"].isin(
        customers_df["customer_id"]
    )

    logger.info(
        "Orders without matching customers: %s",
        orders_without_customers.sum()
    )

    # Check customer records without matching orders
    customers_without_orders = ~customers_df["customer_id"].isin(
        orders_df["customer_id"]
    )

    logger.info(
        "Customer records without matching orders: %s",
        customers_without_orders.sum()
    )

    logger.info("Customer relationship validation completed")


if __name__ == "__main__":
    check_customer_relationship()