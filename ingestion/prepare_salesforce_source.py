
import pandas as pd
from pathlib import Path

SOURCE_FILE = Path("datasets/customers/customers.csv")
OUTPUT_FILE = Path("datasets/test_data/salesforce_customers.csv")

# Read the original clean customer dataset
df = pd.read_csv(SOURCE_FILE)

# Convert creation timestamp to datetime
df["created_at"] = pd.to_datetime(df["created_at"])

# Simulate Salesforce SystemModstamp
df["system_modstamp"] = df["created_at"]

# Save separate Salesforce-like source data
df.to_csv(OUTPUT_FILE, index=False)

print("Salesforce source simulation created successfully!")
print("Total records:", len(df))
print("\nSample records:")

print(
    df[["customer_id", "created_at", "system_modstamp"]]
    .head(5)
    .to_string(index=False)
)

print("\nSystemModstamp data type:", df["system_modstamp"].dtype)
print("Output file:", OUTPUT_FILE)
