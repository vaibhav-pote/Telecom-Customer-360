
import pandas as pd
from pathlib import Path

BATCH_FILE = Path("datasets/test_data/incremental_customers.csv")

df = pd.read_csv(BATCH_FILE)

# Validate batch
total_records = len(df)
unique_customers = df["customer_id"].nunique()
missing_ids = df["customer_id"].isna().sum()

print("Incremental batch validation")
print("----------------------------")
print("Total records:", total_records)
print("Unique customer IDs:", unique_customers)
print("Missing customer IDs:", missing_ids)

if (
    total_records == 10
    and unique_customers == 10
    and missing_ids == 0
):
    print("\nBatch validation PASSED!")
else:
    raise ValueError("Batch validation FAILED!")
