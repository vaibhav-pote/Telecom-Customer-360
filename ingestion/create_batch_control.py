
import pandas as pd
from pathlib import Path

# Batch control table location
CONTROL_FILE = Path("ingestion/batch_control.csv")

# Define tracking columns
columns = [
    "batch_id",
    "dataset_name",
    "records_extracted",
    "records_loaded",
    "batch_status",
    "watermark",
    "started_at",
    "completed_at",
    "error_message"
]

# Create the table only if it does not already exist
if not CONTROL_FILE.exists():
    control_df = pd.DataFrame(columns=columns)
    control_df.to_csv(CONTROL_FILE, index=False)
    print("Batch control table created successfully!")
else:
    print("Batch control table already exists.")

# Display table information
control_df = pd.read_csv(CONTROL_FILE)

print("\nBatch control table columns:")
print(control_df.columns.tolist())

print("\nTotal batch records:", len(control_df))
print("File location:", CONTROL_FILE)
