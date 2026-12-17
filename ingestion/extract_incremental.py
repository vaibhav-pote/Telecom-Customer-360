
import pandas as pd
import json
from pathlib import Path

SOURCE_FILE = Path("datasets/test_data/salesforce_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")
OUTPUT_FILE = Path("datasets/test_data/incremental_customers.csv")

# Read the current watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

last_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Read simulated Salesforce source
df = pd.read_csv(SOURCE_FILE)

df["system_modstamp"] = pd.to_datetime(
    df["system_modstamp"]
)

# Extract records modified after the watermark
incremental_df = df[
    df["system_modstamp"] > last_watermark
].copy()

# Save incremental records
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
incremental_df.to_csv(OUTPUT_FILE, index=False)

print("Incremental extraction completed!")
print("Previous watermark:", last_watermark)
print("Records extracted:", len(incremental_df))
print("Output file:", OUTPUT_FILE)

print("\nExtracted customer records:")
print(
    incremental_df[
        ["customer_id", "system_modstamp"]
    ].to_string(index=False)
)
