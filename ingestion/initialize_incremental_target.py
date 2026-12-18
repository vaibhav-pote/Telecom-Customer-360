
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_FILE = (
    PROJECT_ROOT / "datasets/test_data/salesforce_customers.csv"
)

TARGET_FILE = (
    PROJECT_ROOT / "datasets/test_data/loaded_customers.csv"
)


def main():

    # Protect existing target data
    if TARGET_FILE.exists():
        target_df = pd.read_csv(TARGET_FILE)

        print("Target dataset already exists.")
        print("Existing records:", len(target_df))
        print("Existing target data preserved.")
        return

    # Prevent unsafe initialization of an existing pipeline
    state_files = [
        PROJECT_ROOT / "ingestion/watermark.json",
        PROJECT_ROOT / "ingestion/batch_control.csv"
    ]

    if any(path.exists() for path in state_files):
        raise ValueError(
            "Existing pipeline metadata detected. "
            "Review pipeline state before initializing the target."
        )

    # Validate source availability
    if not SOURCE_FILE.is_file():
        raise FileNotFoundError(
            f"Salesforce source file not found: {SOURCE_FILE}"
        )

    df = pd.read_csv(SOURCE_FILE)

    required_columns = [
        "customer_id",
        "created_at",
        "system_modstamp"
    ]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    if df.empty:
        raise ValueError("Source dataset is empty.")

    # Validate customer primary keys
    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError("Missing customer IDs detected.")

    if ids.duplicated().any():
        raise ValueError("Duplicate customer IDs detected.")

    # Validate source timestamps
    timestamps = pd.to_datetime(
        df["system_modstamp"],
        errors="coerce"
    )

    if timestamps.isna().any():
        raise ValueError("Invalid SystemModstamp values detected.")

    # Create target directory
    TARGET_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # Preserve the original source schema and values
    temp_file = TARGET_FILE.with_suffix(".csv.tmp")

    df.to_csv(temp_file, index=False)

    saved_df = pd.read_csv(temp_file)

    pd.testing.assert_frame_equal(df, saved_df)

    temp_file.replace(TARGET_FILE)

    print("=" * 50)
    print("INITIAL CUSTOMER FULL LOAD")
    print("=" * 50)

    print("Source records:", len(df))
    print("Target records:", len(saved_df))
    print("Unique customers:", ids.nunique())
    print("Duplicate customer IDs:", ids.duplicated().sum())
    print("Latest SystemModstamp:", timestamps.max())
    print("Target file:", TARGET_FILE)

    print("INITIAL TARGET LOAD STATUS: SUCCESS")


if __name__ == "__main__":
    main()
