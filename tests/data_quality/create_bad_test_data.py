
import pandas as pd
from pathlib import Path

# Original customer dataset
SOURCE_FILE = Path("datasets/customers/customers.csv")

# Separate test dataset
OUTPUT_FILE = Path("datasets/test_data/customers_with_issues.csv")

# Read original data
df = pd.read_csv(SOURCE_FILE)

print("Original customer records:", len(df))

# Issue 1: Create a duplicate customer record
duplicate_record = df.iloc[[0]].copy()

# Issue 2: Create a record with missing customer_id
missing_id_record = df.iloc[[1]].copy()
missing_id_record["customer_id"] = None

# Combine original and invalid records
test_df = pd.concat(
    [df, duplicate_record, missing_id_record],
    ignore_index=True
)

# Save separate test dataset
test_df.to_csv(OUTPUT_FILE, index=False)

print("\nTest dataset created successfully!")
print("Total test records:", len(test_df))
print("Duplicate customer IDs:", test_df["customer_id"].duplicated().sum())
print("Missing customer IDs:", test_df["customer_id"].isna().sum())
print("Output file:", OUTPUT_FILE)
