
import pandas as pd
from pathlib import Path

SOURCE_FILE = Path("datasets/customers/customers.csv")
BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

# Start with the initial full-load data
target_df = pd.read_csv(SOURCE_FILE)

# Read the incremental batch
batch_df = pd.read_csv(BATCH_FILE)

# Remove existing versions of customers in the batch
target_df = target_df[
    ~target_df["customer_id"].isin(batch_df["customer_id"])
]

# Insert new records and updated versions
target_df = pd.concat(
    [target_df, batch_df],
    ignore_index=True
)

# Save the updated target
target_df.to_csv(TARGET_FILE, index=False)

print("Simulated target load successful!")
print("Initial full-load records: 1000")
print("Incremental records processed:", len(batch_df))
print("Final target records:", len(target_df))
print("Unique customer IDs:", target_df["customer_id"].nunique())
