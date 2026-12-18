
import pandas as pd
import json
import hashlib
from pathlib import Path

BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")
CONTROL_FILE = Path("ingestion/batch_control.csv")
BATCH_FOLDER = Path("datasets/test_data/batches")

# Validate required files
for file in [BATCH_FILE, WATERMARK_FILE, CONTROL_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Required file not found: {file}")

# Read the actual processed batch
batch_df = pd.read_csv(BATCH_FILE)
control_df = pd.read_csv(CONTROL_FILE)

# Handle empty batches
if batch_df.empty:
    print("No records to archive.")
    raise SystemExit(0)

# Validate primary keys
ids = batch_df["customer_id"].astype("string").str.strip()

if ids.isna().any() or ids.eq("").any():
    raise ValueError("Batch contains missing customer IDs!")

if ids.duplicated().any():
    raise ValueError("Batch contains duplicate customer IDs!")

# Generate deterministic batch ID
expected = batch_df.sort_values(
    "customer_id"
).reset_index(drop=True)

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
    raise ValueError("Successful batch registration not found!")

# Verify record counts
if (
    successful_batch["records_extracted"].iloc[0] != len(batch_df)
    or successful_batch["records_loaded"].iloc[0] != len(batch_df)
):
    raise ValueError("Batch record count mismatch!")

# Read current watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Calculate batch watermark
timestamps = pd.to_datetime(
    batch_df["system_modstamp"],
    errors="raise"
)

if timestamps.isna().any():
    raise ValueError("Invalid batch timestamps!")

batch_watermark = timestamps.max()

registered_watermark = pd.to_datetime(
    successful_batch["watermark"].iloc[0]
)

if batch_watermark != registered_watermark:
    raise ValueError("Registered batch watermark mismatch!")

if watermark < batch_watermark:
    raise ValueError("Watermark has not been advanced!")

# Create archive folder
BATCH_FOLDER.mkdir(parents=True, exist_ok=True)

# Generate dynamic archive filename
output_file = BATCH_FOLDER / f"customers_{batch_id}.csv"

# Prevent duplicate archive creation
if output_file.exists():
    archived_df = pd.read_csv(output_file)

    archived_df = archived_df.sort_values(
        "customer_id"
    ).reset_index(drop=True)

    pd.testing.assert_frame_equal(
        archived_df,
        expected,
        check_dtype=False,
        check_exact=True
    )

    print("Batch already archived successfully.")
    print("Batch ID:", batch_id)
    print("Archive file:", output_file)

    raise SystemExit(0)

# Save through a temporary file
temp_file = output_file.with_suffix(".tmp")

batch_df.to_csv(temp_file, index=False)

# Verify archive content before publishing
archived_df = pd.read_csv(temp_file)

pd.testing.assert_frame_equal(
    archived_df,
    batch_df,
    check_dtype=False,
    check_exact=True
)

temp_file.replace(output_file)

# Display archival report
print("=" * 50)
print("PROCESSED BATCH ARCHIVAL REPORT")
print("=" * 50)

print("Batch ID:", batch_id)
print("Batch status: SUCCESS")
print("Batch watermark:", batch_watermark)
print("Archived records:", len(batch_df))
print("Unique customer IDs:", batch_df["customer_id"].nunique())
print("Archive file:", output_file)

print("\nArchive verification PASSED!")
print("Processed batch archived successfully!")
