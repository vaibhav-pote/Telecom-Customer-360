
import pandas as pd
import json
from pathlib import Path

SOURCE_FILE = Path("datasets/test_data/salesforce_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")
BATCH_FOLDER = Path("datasets/test_data/batches")

BATCH_FOLDER.mkdir(parents=True, exist_ok=True)

with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

source_df = pd.read_csv(SOURCE_FILE)
source_df["system_modstamp"] = pd.to_datetime(
    source_df["system_modstamp"]
)

# Recover records processed in this demonstration batch
batch_df = source_df[
    source_df["system_modstamp"] == watermark
].copy()

output_file = BATCH_FOLDER / "customers_batch_20261211_100000.csv"
batch_df.to_csv(output_file, index=False)

print("Processed batch archived!")
print("Archived records:", len(batch_df))
print("Unique customer IDs:", batch_df["customer_id"].nunique())
print("Archive file:", output_file)
