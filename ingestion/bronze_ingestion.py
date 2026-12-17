
import pandas as pd
from pathlib import Path
from datetime import datetime

BRONZE_PATH = Path("data_lake/bronze")

datasets = [
    "customers",
    "subscriptions",
    "billing",
    "usage",
    "support"
]

print("========== BRONZE INGESTION STARTED ==========")

summary = []

for dataset in datasets:
    file_path = BRONZE_PATH / f"{dataset}.csv"

    if not file_path.exists():
        print(f"ERROR: {dataset}.csv not found")
        continue

    df = pd.read_csv(file_path)

    record_count = len(df)

    summary.append({
        "dataset": dataset,
        "record_count": record_count,
        "status": "SUCCESS",
        "ingestion_time": datetime.now().isoformat()
    })

    print(f"{dataset}: {record_count} records loaded successfully")

summary_df = pd.DataFrame(summary)

summary_df.to_csv(
    BRONZE_PATH / "ingestion_summary.csv",
    index=False
)

print("\n========== INGESTION SUMMARY ==========")
print(summary_df.to_string(index=False))

print("\nBronze ingestion completed!")
