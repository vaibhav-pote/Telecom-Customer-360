
import pandas as pd
from pathlib import Path

SOURCE_FILE = Path("datasets/test_data/salesforce_customers.csv")

df = pd.read_csv(SOURCE_FILE)

df["created_at"] = pd.to_datetime(df["created_at"])
df["system_modstamp"] = pd.to_datetime(df["system_modstamp"])

# Simulated time for today's Salesforce changes
change_time = pd.Timestamp("2026-12-11 10:00:00")

# 1. Update five existing customers
customers_to_update = [
    "CUST00001",
    "CUST00002",
    "CUST00003",
    "CUST00004",
    "CUST00005"
]

df.loc[
    df["customer_id"].isin(customers_to_update),
    "monthly_charge"
] += 10

df.loc[
    df["customer_id"].isin(customers_to_update),
    "system_modstamp"
] = change_time

# 2. Create five new customer records
new_customers = df.head(5).copy()

new_customers["customer_id"] = [
    "CUST01001",
    "CUST01002",
    "CUST01003",
    "CUST01004",
    "CUST01005"
]

new_customers["first_name"] = [
    "Test1", "Test2", "Test3", "Test4", "Test5"
]

new_customers["email"] = [
    "test1@example.com",
    "test2@example.com",
    "test3@example.com",
    "test4@example.com",
    "test5@example.com"
]

new_customers["created_at"] = change_time
new_customers["system_modstamp"] = change_time

# 3. Combine existing and new records
updated_df = pd.concat(
    [df, new_customers],
    ignore_index=True
)

updated_df.to_csv(SOURCE_FILE, index=False)

print("Salesforce changes simulated successfully!")
print("Total source records:", len(updated_df))
print("Existing customers updated:", len(customers_to_update))
print("New customers inserted:", len(new_customers))

print("\nUpdated customer IDs:")
print(customers_to_update)

print("\nNew customer IDs:")
print(new_customers["customer_id"].tolist())

print("\nFinal customer count:", updated_df["customer_id"].nunique())
