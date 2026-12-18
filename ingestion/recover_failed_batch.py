
import pandas as pd
import json
import hashlib
import shutil
import subprocess
import sys

from pathlib import Path
from datetime import datetime

CONTROL_FILE = Path("ingestion/batch_control.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")
FAILED_FOLDER = Path("datasets/test_data/failed_batches")

# Validate required files
for file in [CONTROL_FILE, WATERMARK_FILE, TARGET_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Required file not found: {file}")

# Read batch control table
control_df = pd.read_csv(CONTROL_FILE)

failed_batches = control_df[
    (control_df["batch_status"] == "FAILED") &
    (control_df["dataset_name"] == "customers")
]

if failed_batches.empty:
    print("No failed customer batches pending recovery.")
    raise SystemExit(0)

if len(failed_batches) != 1:
    raise ValueError("Multiple failed batches require explicit selection!")

# Identify failed batch dynamically
index = failed_batches.index[0]
batch_id = control_df.loc[index, "batch_id"]

if (control_df["batch_id"] == batch_id).sum() != 1:
    raise ValueError("Duplicate batch control entries detected!")

recovery_file = FAILED_FOLDER / f"customers_{batch_id}.csv"

if not recovery_file.exists():
    raise FileNotFoundError(f"Recovery file missing: {recovery_file}")

# Read preserved batch
batch_df = pd.read_csv(recovery_file)
target_before = pd.read_csv(TARGET_FILE)

if batch_df.empty:
    raise ValueError("Recovery batch is empty!")

# Validate customer IDs
for name, df in [("Recovery batch", batch_df),
                 ("Target", target_before)]:

    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError(f"{name} contains missing customer IDs!")

    if ids.duplicated().any():
        raise ValueError(f"{name} contains duplicate customer IDs!")

# Verify deterministic batch identity
expected = batch_df.sort_values(
    "customer_id"
).reset_index(drop=True)

batch_content = expected.sort_index(axis=1).to_csv(index=False)

batch_hash = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()[:16]

calculated_batch_id = f"BATCH_{batch_hash}"

if calculated_batch_id != batch_id:
    raise ValueError("Recovery batch identity mismatch!")

# Verify extracted record count
if len(batch_df) != int(control_df.loc[index, "records_extracted"]):
    raise ValueError("Recovery record count mismatch!")

# Read current watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

current_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

watermark_before = WATERMARK_FILE.read_bytes()

# Validate recovery timestamps
timestamps = pd.to_datetime(
    batch_df["system_modstamp"],
    errors="raise"
)

if timestamps.isna().any():
    raise ValueError("Invalid recovery timestamps!")

if (timestamps <= current_watermark).any():
    raise ValueError("Recovery batch contains stale records!")

batch_watermark = timestamps.max()

registered_watermark = pd.to_datetime(
    control_df.loc[index, "watermark"]
)

if batch_watermark != registered_watermark:
    raise ValueError("Batch watermark mismatch!")

# Prevent overwriting a different pending batch
if BATCH_FILE.exists():
    pending_df = pd.read_csv(BATCH_FILE)

    if not pending_df.empty:
        pending = pending_df.sort_values(
            "customer_id"
        ).reset_index(drop=True)

        pd.testing.assert_frame_equal(
            pending[expected.columns],
            expected,
            check_dtype=False,
            check_exact=True
        )

# Calculate expected target count
new_records = (
    ~batch_df["customer_id"].isin(
        target_before["customer_id"]
    )
).sum()

expected_count = len(target_before) + new_records

# Restore preserved batch to working location
temp_file = BATCH_FILE.with_suffix(".tmp")

shutil.copyfile(recovery_file, temp_file)
temp_file.replace(BATCH_FILE)

# Reuse existing UPSERT mechanism
print("Recovering failed batch:", batch_id)
print("\nExecuting existing UPSERT mechanism...\n", flush=True)

subprocess.run(
    [sys.executable, "ingestion/simulate_successful_load.py"],
    check=True
)

# Verify recovered target
target_after = pd.read_csv(TARGET_FILE)

if len(target_after) != expected_count:
    raise ValueError("Recovery reconciliation failed!")

if target_after["customer_id"].duplicated().any():
    raise ValueError("Duplicate customer IDs after recovery!")

# Verify recovered record values
actual = target_after[
    target_after["customer_id"].isin(batch_df["customer_id"])
].sort_values("customer_id").reset_index(drop=True)

pd.testing.assert_frame_equal(
    actual[expected.columns],
    expected,
    check_dtype=False
)

# Verify unchanged customer records
unchanged_before = target_before[
    ~target_before["customer_id"].isin(batch_df["customer_id"])
].sort_values("customer_id").reset_index(drop=True)

unchanged_after = target_after[
    ~target_after["customer_id"].isin(batch_df["customer_id"])
].sort_values("customer_id").reset_index(drop=True)

pd.testing.assert_frame_equal(
    unchanged_after[unchanged_before.columns],
    unchanged_before,
    check_dtype=False
)

# Ensure watermark has not changed during recovery
if WATERMARK_FILE.read_bytes() != watermark_before:
    raise ValueError("Unexpected watermark change!")

# Update existing batch control record
control_df.loc[index, "records_loaded"] = len(batch_df)
control_df.loc[index, "batch_status"] = "SUCCESS"

control_df.loc[index, "completed_at"] = (
    datetime.now().isoformat(timespec="seconds")
)

control_df.loc[index, "error_message"] = ""

# Save batch control safely
temp_file = CONTROL_FILE.with_suffix(".tmp")

control_df.to_csv(temp_file, index=False)
temp_file.replace(CONTROL_FILE)

# Display recovery report
print("\n" + "=" * 50)
print("FAILED BATCH RECOVERY REPORT")
print("=" * 50)

print("Batch ID:", batch_id)
print("Previous status: FAILED")
print("Current status: SUCCESS")
print("Records recovered:", len(batch_df))
print("New records inserted:", new_records)
print("Final target records:", len(target_after))
print("Unique customer IDs:", target_after["customer_id"].nunique())
print("Duplicate customer IDs:", target_after["customer_id"].duplicated().sum())
print("Total batch history records:", len(control_df))
print("Current watermark:", current_watermark)
print("Pending watermark:", batch_watermark)

print("\nRecord-level verification: PASSED")
print("Unchanged customer verification: PASSED")
print("Target reconciliation: PASSED")
print("Watermark protection: PASSED")

print("\nFailed batch recovered successfully!")
