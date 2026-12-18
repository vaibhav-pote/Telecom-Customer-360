
import pandas as pd
import json
from pathlib import Path
from datetime import datetime, timedelta

SOURCE_FILE = Path("datasets/test_data/salesforce_customers.csv")
WATERMARK_FILE = Path("ingestion/watermark.json")

# Read simulated Salesforce source
df = pd.read_csv(SOURCE_FILE)

df["created_at"] = pd.to_datetime(df["created_at"])
df["system_modstamp"] = pd.to_datetime(df["system_modstamp"])

# Read the existing watermark
with open(WATERMARK_FILE, "r") as file:
    watermark_data = json.load(file)

last_watermark = pd.to_datetime(
    watermark_data["last_successful_timestamp"]
)

# Ensure the new timestamp is greater than existing timestamps
change_time = pd.Timestamp(
    max(
        datetime.now().replace(microsecond=0),
        last_watermark.to_pydatetime() + timedelta(seconds=1),
        df["system_modstamp"].max().to_pydatetime() + timedelta(seconds=1)
    )
)

# Update five existing customers
customers_to_update = [
    "CUST00001",
    "CUST00002",
    "CUST00003",
    "CUST00004",
    "CUST00005"
]

update_mask = df["customer_id"].isin(customers_to_update)

df.loc[update_mask, "monthly_charge"] += 10
df.loc[update_mask, "system_modstamp"] = change_time

# Identify the highest existing customer ID
max_customer_id = (
    df["customer_id"]
    .str.replace("CUST", "", regex=False)
    .astype(int)
    .max()
)

# Generate five unique customer IDs
new_customer_ids = [
    f"CUST{max_customer_id + i:05d}"
    for i in range(1, 6)
]

# Create five new customer records
new_customers = df.head(5).copy()

new_customers["customer_id"] = new_customer_ids

new_customers["first_name"] = [
    f"Test{max_customer_id + i}"
    for i in range(1, 6)
]

new_customers["email"] = [
    f"{customer_id.lower()}@example.com"
    for customer_id in new_customer_ids
]

new_customers["created_at"] = change_time
new_customers["system_modstamp"] = change_time

# Combine existing and new records
updated_df = pd.concat(
    [df, new_customers],
    ignore_index=True
)

# Validate primary key uniqueness before saving
if updated_df["customer_id"].duplicated().any():
    raise ValueError("Duplicate customer IDs detected!")

# Save updated Salesforce source
updated_df.to_csv(SOURCE_FILE, index=False)

print("Salesforce changes simulated successfully!")
print("Previous watermark:", last_watermark)
print("New modification timestamp:", change_time)
print("Total source records:", len(updated_df))
print("Existing customers updated:", update_mask.sum())
print("New customers inserted:", len(new_customers))

print("\nUpdated customer IDs:")
print(customers_to_update)

print("\nNew customer IDs:")
print(new_customer_ids)

print("\nFinal unique customer count:",
      updated_df["customer_id"].nunique())

print("Duplicate customer IDs:",
      updated_df["customer_id"].duplicated().sum())
