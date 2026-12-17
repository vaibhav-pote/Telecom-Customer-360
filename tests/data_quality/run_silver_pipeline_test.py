
import pandas as pd
from pathlib import Path

BRONZE_PATH = Path("datasets/test_data/bronze")
SILVER_PATH = Path("datasets/test_data/silver_main_pipeline")
QUARANTINE_PATH = Path("datasets/test_data/quarantine_main_pipeline")

SILVER_PATH.mkdir(parents=True, exist_ok=True)
QUARANTINE_PATH.mkdir(parents=True, exist_ok=True)

datasets = {
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "billing": "bill_id",
    "usage": "usage_id",
    "support": "ticket_id"
}

print("========== TEST BRONZE TO SILVER PIPELINE ==========")

summary = []
valid_customer_ids = set()

for dataset, primary_key in datasets.items():

    print(f"\nProcessing: {dataset}")

    df = pd.read_csv(BRONZE_PATH / f"{dataset}.csv")
    bronze_count = len(df)

    # Missing primary keys
    missing_id = df[df[primary_key].isna()].copy()
    missing_id["rejection_reason"] = f"Missing {primary_key}"

    valid = df[df[primary_key].notna()].copy()

    # Duplicate primary keys
    duplicate_id = valid[
        valid.duplicated(subset=[primary_key], keep="last")
    ].copy()

    duplicate_id["rejection_reason"] = f"Duplicate {primary_key}"

    valid = valid.drop_duplicates(
        subset=[primary_key],
        keep="last"
    ).copy()

    # Customer reference validation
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
        [missing_id, duplicate_id, invalid_reference],
        ignore_index=True
    )

    # Save test outputs
    rejected.to_csv(
        QUARANTINE_PATH / f"{dataset}_invalid.csv",
        index=False
    )

    valid.to_csv(
        SILVER_PATH / f"{dataset}.csv",
        index=False
    )

    if dataset == "customers":
        valid_customer_ids = set(valid["customer_id"].dropna())

    silver_count = len(valid)
    rejected_count = len(rejected)

    reconciliation = bronze_count == silver_count + rejected_count

    if not reconciliation:
        raise ValueError(f"Reconciliation failed: {dataset}")

    summary.append({
        "dataset": dataset,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "missing_id_count": len(missing_id),
        "duplicate_id_count": len(duplicate_id),
        "invalid_reference_count": len(invalid_reference),
        "quarantined_count": rejected_count,
        "reconciliation": "PASSED",
        "status": "SUCCESS"
    })

    print("Bronze records:", bronze_count)
    print("Silver records:", silver_count)
    print("Missing IDs:", len(missing_id))
    print("Duplicate IDs:", len(duplicate_id))
    print("Invalid references:", len(invalid_reference))
    print("Quarantined records:", rejected_count)
    print("Reconciliation:", "PASSED" if reconciliation else "FAILED")

# Save summary
summary_df = pd.DataFrame(summary)

summary_df.to_csv(
    SILVER_PATH / "transformation_summary.csv",
    index=False
)

print("\n========== FINAL TEST SUMMARY ==========")
print(summary_df.to_string(index=False))

print("\nAll test pipeline transformations completed!")
