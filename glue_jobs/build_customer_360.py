
import pandas as pd
from pathlib import Path

SILVER_PATH = Path("data_lake/silver")
GOLD_PATH = Path("data_lake/gold")

print("========== CUSTOMER 360 BUILD STARTED ==========")

# 1. Read Silver datasets
customers = pd.read_csv(SILVER_PATH / "customers.csv")
subscriptions = pd.read_csv(SILVER_PATH / "subscriptions.csv")
billing = pd.read_csv(SILVER_PATH / "billing.csv")
usage = pd.read_csv(SILVER_PATH / "usage.csv")
support = pd.read_csv(SILVER_PATH / "support.csv")

print("All Silver datasets loaded successfully")

# 2. Aggregate subscriptions by customer
subscription_summary = subscriptions.groupby("customer_id").agg(
    total_subscriptions=("subscription_id", "count"),
    active_subscriptions=(
        "subscription_status",
        lambda x: (x == "Active").sum()
    )
).reset_index()

# 3. Aggregate billing by customer
billing_summary = billing.groupby("customer_id").agg(
    total_bills=("bill_id", "count"),
    total_billed_amount=("bill_amount", "sum")
).reset_index()

# 4. Aggregate usage by customer
usage_summary = usage.groupby("customer_id").agg(
    total_data_usage_gb=("data_usage_gb", "sum"),
    total_call_minutes=("call_minutes", "sum"),
    total_sms=("sms_count", "sum")
).reset_index()

# 5. Aggregate support tickets by customer
support_summary = support.groupby("customer_id").agg(
    total_support_tickets=("ticket_id", "count")
).reset_index()

# 6. Join aggregated datasets to customer master
customer_360 = customers.merge(
    subscription_summary, on="customer_id", how="left"
)

customer_360 = customer_360.merge(
    billing_summary, on="customer_id", how="left"
)

customer_360 = customer_360.merge(
    usage_summary, on="customer_id", how="left"
)

customer_360 = customer_360.merge(
    support_summary, on="customer_id", how="left"
)

# 7. Fill missing aggregate values with zero
aggregate_columns = [
    "total_subscriptions",
    "active_subscriptions",
    "total_bills",
    "total_billed_amount",
    "total_data_usage_gb",
    "total_call_minutes",
    "total_sms",
    "total_support_tickets"
]

customer_360[aggregate_columns] = (
    customer_360[aggregate_columns].fillna(0)
)

# 8. Validate one row per customer
assert customer_360["customer_id"].is_unique, (
    "Duplicate customers found in Customer 360!"
)

# 9. Save Gold dataset
customer_360.to_csv(
    GOLD_PATH / "customer_360.csv",
    index=False
)

print("\n========== CUSTOMER 360 RESULTS ==========")
print(f"Total customers: {len(customer_360)}")
print(f"Total columns: {len(customer_360.columns)}")
print(f"Unique customers: {customer_360['customer_id'].nunique()}")

print("\nSample Customer 360 records:")
print(customer_360.head(5).to_string(index=False))

print("\nCustomer 360 dataset created successfully!")
