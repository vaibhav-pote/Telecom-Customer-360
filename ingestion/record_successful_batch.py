
import pandas as pd
from pathlib import Path
from datetime import datetime

CONTROL_FILE = Path("ingestion/batch_control.csv")

# Batch details
batch_record = {
    "batch_id": "BATCH001",
    "dataset_name": "customers",
    "records_extracted": 10,
    "records_loaded": 10,
    "batch_status": "SUCCESS",
    "watermark": "2026-12-11T10:00:00",
    "started_at": datetime.now().isoformat(timespec="seconds"),
    "completed_at": datetime.now().isoformat(timespec="seconds"),
    "error_message": ""
}

# Read existing control table
control_df = pd.read_csv(CONTROL_FILE)

# Prevent duplicate batch IDs
if batch_record["batch_id"] in control_df["batch_id"].values:
    raise ValueError("This batch ID already exists!")

# Add the new batch record
control_df = pd.concat(
    [control_df, pd.DataFrame([batch_record])],
    ignore_index=True
)

control_df.to_csv(CONTROL_FILE, index=False)

print("Successful batch recorded!")
print("\nBatch control table:")
print(control_df.to_string(index=False))
