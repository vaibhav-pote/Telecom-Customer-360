
import pandas as pd
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

TARGET_FILE = (
    PROJECT_ROOT / "datasets/test_data/loaded_customers.csv"
)

WATERMARK_FILE = PROJECT_ROOT / "ingestion/watermark.json"

CONTROL_FILE = PROJECT_ROOT / "ingestion/batch_control.csv"


def main():

    # Protect existing watermark
    if WATERMARK_FILE.exists():

        watermark_data = json.loads(
            WATERMARK_FILE.read_text(encoding="utf-8")
        )

        print("Watermark already exists.")
        print(json.dumps(watermark_data, indent=4))
        print("Existing watermark preserved.")
        return

    # Prevent unsafe initialization
    if CONTROL_FILE.exists():
        control_df = pd.read_csv(CONTROL_FILE)

        if not control_df.empty:
            raise ValueError(
                "Existing batch history detected. "
                "Review pipeline state before initializing watermark."
            )

    # Verify initial target availability
    if not TARGET_FILE.is_file():
        raise FileNotFoundError(
            "Initial target dataset not found. "
            "Execute initialize_incremental_target.py first."
        )

    df = pd.read_csv(TARGET_FILE)

    if df.empty:
        raise ValueError("Target dataset is empty.")

    required_columns = ["customer_id", "system_modstamp"]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Validate customer primary keys
    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError("Missing customer IDs detected.")

    if ids.duplicated().any():
        raise ValueError("Duplicate customer IDs detected.")

    # Validate target timestamps
    timestamps = pd.to_datetime(
        df["system_modstamp"],
        errors="coerce"
    )

    if timestamps.isna().any():
        raise ValueError("Invalid SystemModstamp values detected.")

    # Calculate watermark from successfully loaded target
    initial_watermark = timestamps.max()

    watermark_data = {
        "dataset": "customers",
        "watermark_column": "system_modstamp",
        "last_successful_timestamp": initial_watermark.isoformat()
    }

    # Save through a temporary file
    temp_file = WATERMARK_FILE.with_suffix(".json.tmp")

    temp_file.write_text(
        json.dumps(watermark_data, indent=4),
        encoding="utf-8"
    )

    temp_file.replace(WATERMARK_FILE)

    print("=" * 50)
    print("WATERMARK INITIALIZATION")
    print("=" * 50)

    print("Target records:", len(df))
    print("Unique customers:", ids.nunique())
    print("Initial watermark:", initial_watermark)
    print("Watermark file:", WATERMARK_FILE)

    print("WATERMARK INITIALIZATION: SUCCESS")


if __name__ == "__main__":
    main()
