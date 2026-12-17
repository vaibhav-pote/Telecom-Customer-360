
import pandas as pd
import json
from pathlib import Path

SOURCE_FILE = Path("datasets/customers/customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")

# Read the original full-load customer dataset
df = pd.read_csv(SOURCE_FILE)

df["created_at"] = pd.to_datetime(df["created_at"])

# Find the latest timestamp from the initial full load
initial_watermark = df["created_at"].max()

# Save the watermark
watermark_data = {
    "dataset": "customers",
    "watermark_column": "system_modstamp",
    "last_successful_timestamp": initial_watermark.isoformat()
}

with open(WATERMARK_FILE, "w") as file:
    json.dump(watermark_data, file, indent=4)

print("Initial watermark created successfully!")
print("\nWatermark details:")
print(json.dumps(watermark_data, indent=4))
