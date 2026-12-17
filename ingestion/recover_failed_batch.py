
import pandas as pd
from pathlib import Path
from datetime import datetime

CONTROL_FILE = Path("ingestion/batch_control.csv")
BATCH_FILE = Path(
    "datasets/test_data/batches/customers_batch_20261211_100000.csv"
)
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

BATCH_ID = "BATCH002"

# Read failed batch information
control_df = pd.read_csv(CONTROL_FILE)

batch_index = control_df.index[
    control_df["batch_id"] == BATCH_ID
]

if len(batch_index) == 0:
    raise ValueError("Failed batch not found!")

index = batch_index[0]

if control_df.loc[index, "batch_status"] != "FAILED":
    raise ValueError("Only FAILED batches can be recovered.")

# Read archived batch
batch_df = pd.read_csv(BATCH_FILE)
target_df = pd.read_csv(TARGET_FILE)

# Idempotent upsert using customer_id
target_df = target_df[
    ~target_df["customer_id"].isin(batch_df["customer_id"])
]

target_df = pd.concat(
    [target_df, batch_df],
    ignore_index=True
)

# Verify target
if target_df["customer_id"].duplicated().any():
    raise ValueError("Duplicate customer IDs detected!")

# Save target
target_df.to_csv(TARGET_FILE, index=False)

# Update batch control table
control_df.loc[index, "records_loaded"] = len(batch_df)
control_df.loc[index, "batch_status"] = "SUCCESS"
control_df.loc[index, "completed_at"] = (
    datetime.now().isoformat(timespec="seconds")
)
control_df.loc[index, "error_message"] = ""

control_df.to_csv(CONTROL_FILE, index=False)

print("Failed batch recovered successfully!")
print("Batch ID:", BATCH_ID)
print("Records recovered:", len(batch_df))
print("Final target records:", len(target_df))
print("Unique customer IDs:", target_df["customer_id"].nunique())

print("\nUpdated batch control table:")
print(control_df.to_string(index=False))
