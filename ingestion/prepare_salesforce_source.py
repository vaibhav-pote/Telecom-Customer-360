
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_FILE = PROJECT_ROOT / "datasets/customers/customers.csv"

OUTPUT_FILE = (
    PROJECT_ROOT / "datasets/test_data/salesforce_customers.csv"
)


def main():

    # Protect existing Salesforce simulation data
    if OUTPUT_FILE.exists():
        df = pd.read_csv(OUTPUT_FILE)

        print("Salesforce source already exists.")
        print("Existing records:", len(df))
        print("Existing source data preserved.")
        return

    # Prevent accidental initialization of an existing pipeline
    state_files = [
        PROJECT_ROOT / "datasets/test_data/loaded_customers.csv",
        PROJECT_ROOT / "ingestion/watermark.json",
        PROJECT_ROOT / "ingestion/batch_control.csv"
    ]

    if any(path.exists() for path in state_files):
        raise ValueError(
            "Existing pipeline state detected. "
            "Review pipeline state before creating the source."
        )

    # Validate original source file
    if not SOURCE_FILE.is_file():
        raise FileNotFoundError(
            f"Source file not found: {SOURCE_FILE}"
        )

    df = pd.read_csv(SOURCE_FILE)

    if df.empty:
        raise ValueError("Customer source dataset is empty.")

    required_columns = ["customer_id", "created_at"]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Validate customer IDs
    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError("Missing customer IDs detected.")

    if ids.duplicated().any():
        raise ValueError("Duplicate customer IDs detected.")

    # Validate creation timestamps
    df["created_at"] = pd.to_datetime(
        df["created_at"],
        errors="coerce"
    )

    if df["created_at"].isna().any():
        raise ValueError("Invalid creation timestamps detected.")

    # Simulate Salesforce SystemModstamp
    df["system_modstamp"] = df["created_at"]

    # Create output directory automatically
    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # Save through a temporary file
    temp_file = OUTPUT_FILE.with_suffix(".csv.tmp")

    df.to_csv(temp_file, index=False)
    temp_file.replace(OUTPUT_FILE)

    print("=" * 50)
    print("SALESFORCE SOURCE INITIALIZATION")
    print("=" * 50)

    print("Total records:", len(df))
    print("Unique customers:", ids.nunique())
    print("Duplicate customer IDs:", ids.duplicated().sum())
    print("Latest SystemModstamp:", df["system_modstamp"].max())
    print("Output file:", OUTPUT_FILE)

    print("SALESFORCE SOURCE INITIALIZATION: SUCCESS")


if __name__ == "__main__":
    main()
