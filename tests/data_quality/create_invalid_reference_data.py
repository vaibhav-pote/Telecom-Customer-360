
import pandas as pd
from pathlib import Path

# Source subscription dataset
SOURCE_FILE = Path("datasets/subscriptions/subscriptions.csv")

# Test output
OUTPUT_FILE = Path(
    "datasets/test_data/subscriptions_with_invalid_reference.csv"
)

# Read original subscriptions
df = pd.read_csv(SOURCE_FILE)

print("Original subscription records:", len(df))

# Create an invalid subscription record
invalid_record = df.iloc[[0]].copy()

invalid_record["subscription_id"] = "SUB99999"
invalid_record["customer_id"] = "CUST99999"

# Add invalid record to test dataset
test_df = pd.concat(
    [df, invalid_record],
    ignore_index=True
)

# Save separately
test_df.to_csv(OUTPUT_FILE, index=False)

print("\nInvalid-reference test dataset created!")
print("Total records:", len(test_df))
print("Invalid customer ID:", "CUST99999")
print("Output file:", OUTPUT_FILE)
