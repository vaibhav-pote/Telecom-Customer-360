
import pandas as pd
from pathlib import Path

BRONZE_PATH = Path("data_lake/bronze")
SILVER_PATH = Path("data_lake/silver")
QUARANTINE_PATH = Path("data_lake/quarantine")

# Dataset configuration
datasets = {
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "billing": "bill_id",
    "usage": "usage_id",
    "support": "ticket_id"
}

print("========== BRONZE TO SILVER PIPELINE ==========")

# Load valid customer IDs for reference validation
customers = pd.read_csv(BRONZE_PATH / "customers.csv")
valid_customer_ids = set(
    customers["customer_id"].dropna()
)

summary = []

for dataset, primary_key in datasets.items():

    print(f"\nProcessing: {dataset}")

    df = pd.read_csv(BRONZE_PATH / f"{dataset}.csv")
    bronze_count = len(df)

    # Separate records with missing primary IDs
    missing_id = df[df[primary_key].isna()].copy()
    missing_id["rejection_reason"] = f"Missing {primary_key}"

    # Keep records with valid primary IDs
    valid = df[df[primary_key].notna()].copy()

    # Remove duplicate primary IDs
    valid = valid.drop_duplicates(
        subset=[primary_key],
        keep="last"
    )

    # Validate customer references for child datasets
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

    # Combine rejected records
    rejected = pd.concat(
        [missing_id, invalid_reference],
        ignore_index=True
    )

    # Save rejected records
    if not rejected.empty:
        rejected.to_csv(
            QUARANTINE_PATH / f"{dataset}_invalid.csv",
            index=False
        )

    # Save clean records
    valid.to_csv(
        SILVER_PATH / f"{dataset}.csv",
        index=False
    )

    silver_count = len(valid)
    rejected_count = len(rejected)

    summary.append({
        "dataset": dataset,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantined_count": rejected_count,
        "status": "SUCCESS"
    })

    print(f"Bronze records: {bronze_count}")
    print(f"Silver records: {silver_count}")
    print(f"Quarantined records: {rejected_count}")

# Save transformation summary
summary_df = pd.DataFrame(summary)

summary_df.to_csv(
    SILVER_PATH / "transformation_summary.csv",
    index=False
)

print("\n========== FINAL TRANSFORMATION SUMMARY ==========")
print(summary_df.to_string(index=False))

print("\nAll Silver transformations completed!")
