
import pandas as pd
from pathlib import Path
from datetime import datetime

CONTROL_FILE = Path("ingestion/batch_control.csv")

batch_record = {
    "batch_id": "BATCH002",
    "dataset_name": "customers",
    "records_extracted": 10,
    "records_loaded": 0,
    "batch_status": "FAILED",
    "watermark": "2026-12-11T10:00:00",
    "started_at": datetime.now().isoformat(timespec="seconds"),
    "completed_at": datetime.now().isoformat(timespec="seconds"),
    "error_message": "Simulated Redshift connection failure"
}

control_df = pd.read_csv(CONTROL_FILE)

if batch_record["batch_id"] in control_df["batch_id"].values:
    raise ValueError("This batch ID already exists!")

control_df = pd.concat(
    [control_df, pd.DataFrame([batch_record])],
    ignore_index=True
)

control_df.to_csv(CONTROL_FILE, index=False)

print("Failed batch recorded!")
print("\nUpdated batch control table:")
print(control_df.to_string(index=False))
