
import pandas as pd
import json
from pathlib import Path

WATERMARK_FILE = Path("ingestion/watermark.json")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

# Confirm that the target load completed successfully
if not TARGET_FILE.exists():
    raise FileNotFoundError("Target file not found. Watermark not updated.")

target_df = pd.read_csv(TARGET_FILE)
batch_df = pd.read_csv(BATCH_FILE)

# Verify that every batch customer exists in the target
if not batch_df["customer_id"].isin(target_df["customer_id"]).all():
    raise ValueError("Some batch records are missing from target.")

# Read existing watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

old_watermark = watermark_data["last_successful_timestamp"]

# Find the latest timestamp successfully processed
batch_df["system_modstamp"] = pd.to_datetime(
    batch_df["system_modstamp"]
)

new_watermark = batch_df["system_modstamp"].max()

watermark_data["last_successful_timestamp"] = (
    new_watermark.isoformat()
)

# Save updated watermark
with open(WATERMARK_FILE, "w") as file:
    json.dump(watermark_data, file, indent=4)

print("Watermark updated successfully!")
print("Previous watermark:", old_watermark)
print("New watermark:", new_watermark)
