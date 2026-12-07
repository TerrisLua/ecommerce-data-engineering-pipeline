import os
import logging
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)

# Locate the project root
PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)

# Locate the raw data folder
RAW_DIR = os.path.join(
    PROJECT_ROOT, "data", "raw"
)

def profile_datasets():

    # Get all CSV files from the raw data folder
    csv_files = [
        filename
        for filename in os.listdir(RAW_DIR)
        if filename.lower().endswith(".csv")
    ]

    logger.info("Total CSV files found: %s", len(csv_files))

    # Profile each CSV dataset
    for filename in csv_files:

        # Construct the full file path
        file_path = os.path.join(RAW_DIR, filename)

        # Read the CSV file
        df = pd.read_csv(file_path)

        # Log dataset information
        logger.info("Dataset: %s", filename)
        logger.info("Total rows: %s", len(df))
        logger.info("Total columns: %s", len(df.columns))

        # Check missing values across all columns
        logger.info(
            "Missing values by column:\n%s",
            df.isna().sum().to_string()
        )
        # Count distinct values in every column
        logger.info(
            "Distinct values by column:\n%s",
            df.nunique().to_string()
        )

if __name__ == "__main__":
    profile_datasets()
