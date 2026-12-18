
import pandas as pd
import json
from pathlib import Path

BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")

# Check required files
if not BATCH_FILE.exists():
    raise FileNotFoundError("Incremental batch file not found!")

if not WATERMARK_FILE.exists():
    raise FileNotFoundError("Watermark file not found!")

# Read incremental batch
df = pd.read_csv(BATCH_FILE)

# Validate required columns
required_columns = ["customer_id", "system_modstamp"]

for column in required_columns:
    if column not in df.columns:
        raise ValueError(f"Missing required column: {column}")

# Read existing watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

last_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Convert modification timestamps
df["system_modstamp"] = pd.to_datetime(
    df["system_modstamp"],
    errors="coerce"
)

# Validate batch records
total_records = len(df)

customer_ids = df["customer_id"].astype("string").str.strip()

unique_customers = customer_ids.nunique()

missing_ids = (
    customer_ids.isna() | customer_ids.eq("")
).sum()

duplicate_ids = customer_ids.duplicated().sum()

invalid_timestamps = df["system_modstamp"].isna().sum()

old_timestamps = (
    df["system_modstamp"] <= last_watermark
).sum()

# Display validation report
print("=" * 50)
print("INCREMENTAL BATCH VALIDATION")
print("=" * 50)

print("Previous watermark:", last_watermark)
print("Total records:", total_records)
print("Unique customer IDs:", unique_customers)
print("Missing customer IDs:", missing_ids)
print("Duplicate customer IDs:", duplicate_ids)
print("Invalid timestamps:", invalid_timestamps)
print("Records at or below watermark:", old_timestamps)

# Final validation
if total_records == 0:
    print("\nBatch status: NO NEW DATA")

elif (
    total_records == unique_customers
    and missing_ids == 0
    and duplicate_ids == 0
    and invalid_timestamps == 0
    and old_timestamps == 0
):
    print("\nBatch validation PASSED!")

else:
    raise ValueError("Batch validation FAILED!")
