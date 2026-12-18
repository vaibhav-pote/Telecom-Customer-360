
import pandas as pd
import json
import hashlib
import shutil
from pathlib import Path
from datetime import datetime

CONTROL_FILE = Path("ingestion/batch_control.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")
FAILED_FOLDER = Path("datasets/test_data/failed_batches")

# Validate required files
for file in [
    CONTROL_FILE, WATERMARK_FILE, BATCH_FILE, TARGET_FILE
]:
    if not file.exists():
        raise FileNotFoundError(f"Required file not found: {file}")

# Read batch and control table
batch_df = pd.read_csv(BATCH_FILE)
control_df = pd.read_csv(CONTROL_FILE)

if batch_df.empty:
    raise ValueError("No incremental records available!")

# Validate customer IDs
ids = batch_df["customer_id"].astype("string").str.strip()

if ids.isna().any() or ids.eq("").any():
    raise ValueError("Missing customer IDs detected!")

if ids.duplicated().any():
    raise ValueError("Duplicate customer IDs detected!")

# Capture existing target and watermark checksums
target_hash_before = hashlib.sha256(
    TARGET_FILE.read_bytes()
).hexdigest()

watermark_hash_before = hashlib.sha256(
    WATERMARK_FILE.read_bytes()
).hexdigest()

# Read current watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

current_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Validate batch timestamps
timestamps = pd.to_datetime(
    batch_df["system_modstamp"],
    errors="raise"
)

if timestamps.isna().any():
    raise ValueError("Invalid batch timestamps!")

if (timestamps <= current_watermark).any():
    raise ValueError("Batch contains stale records!")

batch_watermark = timestamps.max()

# Generate deterministic batch ID
expected = batch_df.sort_values(
    "customer_id"
).reset_index(drop=True)

batch_content = expected.sort_index(axis=1).to_csv(index=False)

batch_hash = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()[:16]

batch_id = f"BATCH_{batch_hash}"

# Prevent duplicate batch registration
if batch_id in control_df["batch_id"].values:
    raise ValueError("This batch is already registered!")

# Preserve failed batch for recovery
FAILED_FOLDER.mkdir(parents=True, exist_ok=True)

failed_file = FAILED_FOLDER / f"customers_{batch_id}.csv"

if failed_file.exists():
    if failed_file.read_bytes() != BATCH_FILE.read_bytes():
        raise ValueError("Existing recovery file mismatch!")
else:
    temp_file = failed_file.with_suffix(".tmp")
    shutil.copyfile(BATCH_FILE, temp_file)
    temp_file.replace(failed_file)

# Record simulated failure
failure_time = datetime.now().isoformat(timespec="seconds")

batch_record = {
    "batch_id": batch_id,
    "dataset_name": "customers",
    "records_extracted": len(batch_df),
    "records_loaded": 0,
    "batch_status": "FAILED",
    "watermark": batch_watermark.isoformat(),
    "started_at": failure_time,
    "completed_at": failure_time,
    "error_message": "Simulated target connection failure"
}

control_df = pd.concat(
    [control_df, pd.DataFrame([batch_record])],
    ignore_index=True
)

# Save batch control safely
temp_file = CONTROL_FILE.with_suffix(".tmp")
control_df.to_csv(temp_file, index=False)
temp_file.replace(CONTROL_FILE)

# Verify failure isolation
target_hash_after = hashlib.sha256(
    TARGET_FILE.read_bytes()
).hexdigest()

watermark_hash_after = hashlib.sha256(
    WATERMARK_FILE.read_bytes()
).hexdigest()

if target_hash_before != target_hash_after:
    raise ValueError("Target changed during failure simulation!")

if watermark_hash_before != watermark_hash_after:
    raise ValueError("Watermark changed during failure simulation!")

# Display failure report
print("=" * 50)
print("FAILURE SIMULATION REPORT")
print("=" * 50)

print("Batch ID:", batch_id)
print("Records extracted:", len(batch_df))
print("Records loaded: 0")
print("Batch status: FAILED")
print("Current watermark:", current_watermark)
print("Pending batch watermark:", batch_watermark)
print("Recovery file:", failed_file)
print("Total batch history records:", len(control_df))

print("\nTarget unchanged: PASSED")
print("Watermark unchanged: PASSED")
print("Failed batch preservation: PASSED")

print("\nFailure simulation completed successfully!")