
import pandas as pd
from pathlib import Path
from datetime import datetime
import json
import hashlib

CONTROL_FILE = Path("ingestion/batch_control.csv")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")

# Validate required files
for file in [CONTROL_FILE, BATCH_FILE, TARGET_FILE, WATERMARK_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Required file not found: {file}")

# Read batch, target and control data
batch_df = pd.read_csv(BATCH_FILE)
target_df = pd.read_csv(TARGET_FILE)
control_df = pd.read_csv(CONTROL_FILE)

# Handle empty batches
if batch_df.empty:
    print("No new records. Batch registration skipped.")
    raise SystemExit(0)

# Validate primary keys
for name, df in [("Batch", batch_df), ("Target", target_df)]:
    if df["customer_id"].isna().any():
        raise ValueError(f"{name} contains missing customer IDs!")

    if df["customer_id"].duplicated().any():
        raise ValueError(f"{name} contains duplicate customer IDs!")

# Verify loaded records against incremental batch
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

# Read previous watermark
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

# Generate deterministic batch ID
batch_content = expected.sort_index(axis=1).to_csv(index=False)

batch_hash = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()[:16]

batch_id = f"BATCH_{batch_hash}"

# Prevent duplicate batch registration
existing_batch = control_df[
    control_df["batch_id"] == batch_id
]

if not existing_batch.empty:
    if existing_batch["batch_status"].eq("SUCCESS").all():
        print("Batch already recorded successfully.")
        print("Batch ID:", batch_id)
        raise SystemExit(0)

    raise ValueError("Existing batch requires recovery!")

# Prevent processing stale batches
if (timestamps <= old_watermark).any():
    raise ValueError("Batch contains records at or below watermark!")

# Record verified successful batch
batch_record = {
    "batch_id": batch_id,
    "dataset_name": "customers",
    "records_extracted": len(batch_df),
    "records_loaded": len(actual),
    "batch_status": "SUCCESS",
    "watermark": new_watermark.isoformat(),
    "started_at": "",
    "completed_at": datetime.now().isoformat(timespec="seconds"),
    "error_message": ""
}

# Preserve existing batch history
control_df = pd.concat(
    [control_df, pd.DataFrame([batch_record])],
    ignore_index=True
)

# Save control table safely
temp_file = CONTROL_FILE.with_suffix(".tmp")

control_df.to_csv(temp_file, index=False)
temp_file.replace(CONTROL_FILE)

# Display batch registration report
print("=" * 50)
print("BATCH CONTROL REPORT")
print("=" * 50)

print("Batch ID:", batch_id)
print("Dataset: customers")
print("Records extracted:", len(batch_df))
print("Records loaded:", len(actual))
print("Batch status: SUCCESS")
print("Previous watermark:", old_watermark)
print("Batch watermark:", new_watermark)
print("Total batch history records:", len(control_df))

print("\nSuccessful batch recorded!")
