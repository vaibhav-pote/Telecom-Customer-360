
import pandas as pd
import json
import hashlib
from pathlib import Path

WATERMARK_FILE = Path("ingestion/watermark.json")
CONTROL_FILE = Path("ingestion/batch_control.csv")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

# Validate required files
for file in [WATERMARK_FILE, CONTROL_FILE, BATCH_FILE, TARGET_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Required file not found: {file}")

# Read required datasets
batch_df = pd.read_csv(BATCH_FILE)
target_df = pd.read_csv(TARGET_FILE)
control_df = pd.read_csv(CONTROL_FILE)

# Handle empty batch
if batch_df.empty:
    print("No new records. Watermark unchanged.")
    raise SystemExit(0)

# Validate customer primary keys
for name, df in [("Batch", batch_df), ("Target", target_df)]:
    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError(f"{name} contains missing customer IDs!")

    if ids.duplicated().any():
        raise ValueError(f"{name} contains duplicate customer IDs!")

# Verify actual target records
expected = batch_df.sort_values(
    "customer_id"
).reset_index(drop=True)

actual = target_df[
    target_df["customer_id"].isin(batch_df["customer_id"])
].sort_values("customer_id").reset_index(drop=True)

pd.testing.assert_frame_equal(
    actual[expected.columns],
    expected,
    check_dtype=False
)

# Generate the same deterministic batch ID
batch_content = expected.sort_index(axis=1).to_csv(index=False)

batch_hash = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()[:16]

batch_id = f"BATCH_{batch_hash}"

# Verify successful batch registration
successful_batch = control_df[
    (control_df["batch_id"] == batch_id)
    & (control_df["dataset_name"] == "customers")
    & (control_df["batch_status"] == "SUCCESS")
]

if len(successful_batch) != 1:
    raise ValueError("Exactly one successful batch entry is required!")

# Verify batch record counts
if (
    successful_batch["records_extracted"].iloc[0] != len(batch_df)
    or successful_batch["records_loaded"].iloc[0] != len(actual)
):
    raise ValueError("Batch control record counts do not match!")

# Read current watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

old_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Calculate new watermark
timestamps = pd.to_datetime(
    batch_df["system_modstamp"],
    errors="raise"
)

if timestamps.isna().any():
    raise ValueError("Invalid batch timestamps!")

new_watermark = timestamps.max()

# Verify registered batch watermark
registered_watermark = pd.to_datetime(
    successful_batch["watermark"].iloc[0]
)

if new_watermark != registered_watermark:
    raise ValueError("Batch control watermark mismatch!")

# Prevent watermark rollback
if new_watermark < old_watermark:
    raise ValueError("Watermark rollback is not allowed!")

# Handle repeated execution
if new_watermark == old_watermark:
    print("Watermark already updated.")
    print("Current watermark:", old_watermark)
    raise SystemExit(0)

# Prevent stale records in a new batch
if (timestamps <= old_watermark).any():
    raise ValueError("Batch contains stale records!")

# Update watermark
watermark_data["last_successful_timestamp"] = (
    new_watermark.isoformat()
)

# Save through a temporary file
temp_file = WATERMARK_FILE.with_suffix(".tmp")

with open(temp_file, "w") as file:
    json.dump(watermark_data, file, indent=4)

temp_file.replace(WATERMARK_FILE)

# Display watermark report
print("=" * 50)
print("WATERMARK UPDATE REPORT")
print("=" * 50)

print("Batch ID:", batch_id)
print("Batch status: SUCCESS")
print("Verified target records:", len(actual))
print("Previous watermark:", old_watermark)
print("New watermark:", new_watermark)

print("\nWatermark updated successfully!")
