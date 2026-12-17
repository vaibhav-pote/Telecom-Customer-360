
import pandas as pd
from pathlib import Path

# Input test dataset
SOURCE_FILE = Path("datasets/test_data/customers_with_issues.csv")

# Separate test output folders
SILVER_TEST_PATH = Path("datasets/test_data/silver")
QUARANTINE_TEST_PATH = Path("datasets/test_data/quarantine")

SILVER_TEST_PATH.mkdir(parents=True, exist_ok=True)
QUARANTINE_TEST_PATH.mkdir(parents=True, exist_ok=True)

print("========== SILVER DATA QUALITY TEST ==========")

# Read test data
df = pd.read_csv(SOURCE_FILE)

print("Input records:", len(df))

# 1. Identify missing customer IDs
missing_id = df[df["customer_id"].isna()].copy()
missing_id["rejection_reason"] = "Missing customer_id"

# 2. Exclude missing IDs
valid = df[df["customer_id"].notna()].copy()

# 3. Identify duplicate customer IDs
duplicate_id = valid[
    valid.duplicated(subset=["customer_id"], keep="last")
].copy()

duplicate_id["rejection_reason"] = "Duplicate customer_id"

# 4. Keep the latest occurrence
clean = valid.drop_duplicates(
    subset=["customer_id"],
    keep="last"
).copy()

# 5. Combine rejected records
rejected = pd.concat(
    [missing_id, duplicate_id],
    ignore_index=True
)

# 6. Save outputs
clean.to_csv(SILVER_TEST_PATH / "customers.csv", index=False)
rejected.to_csv(QUARANTINE_TEST_PATH / "customers_invalid.csv", index=False)

# 7. Display results
print("\n========== TEST RESULTS ==========")
print("Input records:", len(df))
print("Valid Silver records:", len(clean))
print("Quarantined records:", len(rejected))
print("Missing IDs:", len(missing_id))
print("Duplicate IDs:", len(duplicate_id))

print("\nRejection reasons:")
print(rejected["rejection_reason"].value_counts())

# 8. Verify expected results
assert len(df) == 1002
assert len(clean) == 1000
assert len(rejected) == 2
assert len(missing_id) == 1
assert len(duplicate_id) == 1

print("\nAll quarantine tests passed!")
