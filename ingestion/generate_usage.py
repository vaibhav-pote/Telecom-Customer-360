
import pandas as pd
import random
from faker import Faker
from datetime import datetime

fake = Faker()
Faker.seed(42)
random.seed(42)

customers = pd.read_csv("datasets/customers/customers.csv")

usage_records = []

for i, customer_id in enumerate(customers["customer_id"], start=1):

    usage = {
        "usage_id": f"USE{i:05d}",
        "customer_id": customer_id,
        "usage_date": fake.date_between(
            start_date="-90d",
            end_date="today"
        ),
        "data_usage_gb": round(random.uniform(0.5, 100), 2),
        "call_minutes": random.randint(0, 2000),
        "sms_count": random.randint(0, 500),
        "roaming_usage_gb": round(random.uniform(0, 20), 2),
        "created_at": datetime.now()
    }

    usage_records.append(usage)

df = pd.DataFrame(usage_records)

df.to_csv(
    "datasets/usage/usage.csv",
    index=False
)

print("Usage data generated successfully!")
print("Total records:", len(df))
print(df.head())

print("\n--- DATA QUALITY CHECKS ---")
print("Duplicate usage IDs:",
      df["usage_id"].duplicated().sum())

print("Missing customer IDs:",
      df["customer_id"].isnull().sum())

print("Unique customer IDs:",
      df["customer_id"].nunique())
