
import pandas as pd
from pathlib import Path

BRONZE_PATH = Path("data_lake/bronze")
SILVER_PATH = Path("data_lake/silver")
QUARANTINE_PATH = Path("data_lake/quarantine")

SILVER_PATH.mkdir(parents=True, exist_ok=True)
QUARANTINE_PATH.mkdir(parents=True, exist_ok=True)

# Dataset configuration
datasets = {
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "billing": "bill_id",
    "usage": "usage_id",
    "support": "ticket_id"
}

print("========== BRONZE TO SILVER PIPELINE ==========")

summary = []
valid_customer_ids = set()

for dataset, primary_key in datasets.items():

    print(f"\nProcessing: {dataset}")

    df = pd.read_csv(BRONZE_PATH / f"{dataset}.csv")
    bronze_count = len(df)

    # 1. Identify records with missing primary keys
    missing_id = df[df[primary_key].isna()].copy()
    missing_id["rejection_reason"] = f"Missing {primary_key}"

    # Continue with records having primary keys
    valid = df[df[primary_key].notna()].copy()

    # 2. Identify duplicate primary keys
    duplicate_id = valid[
        valid.duplicated(subset=[primary_key], keep="last")
    ].copy()

    duplicate_id["rejection_reason"] = (
        f"Duplicate {primary_key}"
    )

    # Retain the last occurrence of each primary key
    valid = valid.drop_duplicates(
        subset=[primary_key],
        keep="last"
    ).copy()

    # 3. Validate customer references in child datasets
    invalid_reference = pd.DataFrame()

    if dataset != "customers":

        invalid_reference = valid[
            ~valid["customer_id"].isin(valid_customer_ids)
        ].copy()

        invalid_reference["rejection_reason"] = (
            "Invalid customer_id reference"
        )

        valid = valid[
            valid["customer_id"].isin(valid_customer_ids)
        ].copy()

    # 4. Combine all rejected records
    rejected = pd.concat(
        [missing_id, duplicate_id, invalid_reference],
        ignore_index=True
    )

    # 5. Save quarantined records
    rejected.to_csv(
        QUARANTINE_PATH / f"{dataset}_invalid.csv",
        index=False
    )

    # 6. Save clean Silver records
    valid.to_csv(
        SILVER_PATH / f"{dataset}.csv",
        index=False
    )

    # Use validated Silver customers as the reference master
    if dataset == "customers":
        valid_customer_ids = set(valid["customer_id"].dropna())

    silver_count = len(valid)
    missing_count = len(missing_id)
    duplicate_count = len(duplicate_id)
    invalid_reference_count = len(invalid_reference)
    rejected_count = len(rejected)

    # 7. Reconciliation check
    reconciliation_passed = (
        bronze_count == silver_count + rejected_count
    )

    if not reconciliation_passed:
        raise ValueError(
            f"Record reconciliation failed for {dataset}"
        )

    summary.append({
        "dataset": dataset,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "missing_id_count": missing_count,
        "duplicate_id_count": duplicate_count,
        "invalid_reference_count": invalid_reference_count,
        "quarantined_count": rejected_count,
        "reconciliation": "PASSED",
        "status": "SUCCESS"
    })

    print(f"Bronze records: {bronze_count}")
    print(f"Silver records: {silver_count}")
    print(f"Missing primary IDs: {missing_count}")
    print(f"Duplicate primary IDs: {duplicate_count}")
    print(f"Invalid customer references: {invalid_reference_count}")
    print(f"Quarantined records: {rejected_count}")
    print(f"Reconciliation: {'PASSED' if reconciliation_passed else 'FAILED'}")

# 8. Save final transformation summary
summary_df = pd.DataFrame(summary)

summary_df.to_csv(
    SILVER_PATH / "transformation_summary.csv",
    index=False
)

print("\n========== FINAL TRANSFORMATION SUMMARY ==========")
print(summary_df.to_string(index=False))

print("\nAll Silver transformations completed successfully!")
