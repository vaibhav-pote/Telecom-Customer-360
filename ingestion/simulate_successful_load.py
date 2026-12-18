
import pandas as pd
from pathlib import Path

BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

# Verify that the initial full load is completed
if not TARGET_FILE.is_file():
    raise FileNotFoundError(
        "Target dataset not found. "
        "Execute initialize_incremental_target.py first."
    )

# Read existing target dataset
target_df = pd.read_csv(TARGET_FILE)

print("Existing target dataset loaded.")

# Read incremental batch
batch_df = pd.read_csv(BATCH_FILE)

initial_count = len(target_df)

# Validate primary keys
for name, df in [("Target", target_df), ("Batch", batch_df)]:
    ids = df["customer_id"].astype("string").str.strip()

    if ids.isna().any() or ids.eq("").any():
        raise ValueError(f"{name} contains missing customer IDs!")

    if ids.duplicated().any():
        raise ValueError(f"{name} contains duplicate customer IDs!")

    df["customer_id"] = ids

# Handle empty incremental batch
if batch_df.empty:
    print("No new records to process.")
    raise SystemExit(0)

# Validate schema
if set(target_df.columns) != set(batch_df.columns):
    raise ValueError("Target and batch schemas do not match!")

# Identify inserts and matching records
update_mask = batch_df["customer_id"].isin(
    target_df["customer_id"]
)

updates = update_mask.sum()
inserts = len(batch_df) - updates

# Remove previous versions of matching customers
remaining_df = target_df[
    ~target_df["customer_id"].isin(batch_df["customer_id"])
]

# Perform UPSERT
final_df = pd.concat(
    [remaining_df, batch_df],
    ignore_index=True
)

# Validate final target
expected_count = initial_count + inserts

if len(final_df) != expected_count:
    raise ValueError("Target reconciliation failed!")

if final_df["customer_id"].duplicated().any():
    raise ValueError("Duplicate customer IDs in final target!")

# Save through a temporary file
TARGET_FILE.parent.mkdir(parents=True, exist_ok=True)

temp_file = TARGET_FILE.with_suffix(".tmp")

final_df.to_csv(temp_file, index=False)
temp_file.replace(TARGET_FILE)

# Display execution report
print("=" * 50)
print("INCREMENTAL UPSERT REPORT")
print("=" * 50)

print("Initial target records:", initial_count)
print("Incremental records processed:", len(batch_df))
print("New records inserted:", inserts)
print("Existing records matched:", updates)
print("Final target records:", len(final_df))
print("Expected target records:", expected_count)
print("Unique customer IDs:", final_df["customer_id"].nunique())
print("Duplicate customer IDs:", final_df["customer_id"].duplicated().sum())

print("\nTarget reconciliation PASSED!")
print("Incremental UPSERT completed successfully!")
