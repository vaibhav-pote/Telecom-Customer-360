
import pandas as pd
from pathlib import Path

CONTROL_FILE = Path("ingestion/batch_control.csv")
TARGET_FILE = Path("datasets/test_data/loaded_customers.csv")

# Read batch control and target data
control_df = pd.read_csv(CONTROL_FILE)
target_df = pd.read_csv(TARGET_FILE)

# Check batch statuses
successful_batches = control_df[
    control_df["batch_status"] == "SUCCESS"
]

failed_batches = control_df[
    control_df["batch_status"] == "FAILED"
]

# Check target data
total_records = len(target_df)
unique_customers = target_df["customer_id"].nunique()
duplicate_customers = target_df["customer_id"].duplicated().sum()

print("BATCH RECOVERY VERIFICATION")
print("---------------------------")
print("Total batches:", len(control_df))
print("Successful batches:", len(successful_batches))
print("Failed batches:", len(failed_batches))
print("Target records:", total_records)
print("Unique customer IDs:", unique_customers)
print("Duplicate customer IDs:", duplicate_customers)

# Assertions
assert len(successful_batches) == 2
assert len(failed_batches) == 0
assert total_records == 1005
assert unique_customers == 1005
assert duplicate_customers == 0

print("\nALL RECOVERY CHECKS PASSED!")
