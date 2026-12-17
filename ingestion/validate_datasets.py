
import pandas as pd
from pathlib import Path

# Project dataset locations
base_path = Path("datasets")

files = {
    "customers": base_path / "customers/customers.csv",
    "subscriptions": base_path / "subscriptions/subscriptions.csv",
    "billing": base_path / "billing/billing.csv",
    "usage": base_path / "usage/usage.csv",
    "support": base_path / "support/support.csv"
}

# Primary ID column for each dataset
primary_keys = {
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "billing": "bill_id",
    "usage": "usage_id",
    "support": "ticket_id"
}

# Load all datasets
dataframes = {}

for name, path in files.items():
    if not path.exists():
        raise FileNotFoundError(f"Missing file: {path}")

    dataframes[name] = pd.read_csv(path)

# Customer master reference
customer_ids = set(dataframes["customers"]["customer_id"])

print("\n========== DATASET VALIDATION ==========")

all_passed = True

for name, df in dataframes.items():

    primary_key = primary_keys[name]

    duplicates = df[primary_key].duplicated().sum()
    missing_keys = df[primary_key].isnull().sum()
    missing_customer_ids = (
        df["customer_id"].isnull().sum()
        if "customer_id" in df.columns
        else 0
    )

    print(f"\nDataset: {name}")
    print("Total records:", len(df))
    print("Duplicate primary IDs:", duplicates)
    print("Missing primary IDs:", missing_keys)

    if name != "customers":
        invalid_customers = (
            ~df["customer_id"].isin(customer_ids)
        ).sum()

        print("Invalid customer references:", invalid_customers)

        if invalid_customers > 0:
            all_passed = False

    if duplicates > 0 or missing_keys > 0:
        all_passed = False

    if len(df) != 1000:
        all_passed = False

print("\n========== FINAL RESULT ==========")

if all_passed:
    print("ALL DATASET VALIDATIONS PASSED!")
else:
    print("VALIDATION FAILED. Please investigate the results.")
