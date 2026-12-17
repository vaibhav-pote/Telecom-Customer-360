import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()
Faker.seed(42)
random.seed(42)

# Read existing customers
customers = pd.read_csv("datasets/customers/customers.csv")

subscriptions = []

for i, customer_id in enumerate(customers["customer_id"], start=1):

    start_date = fake.date_between(
        start_date="-4y",
        end_date="today"
    )

    subscription = {
        "subscription_id": f"SUB{i:05d}",
        "customer_id": customer_id,
        "plan_name": random.choice(
            ["Basic", "Standard", "Premium"]
        ),
        "start_date": start_date,
        "end_date": (
            start_date + timedelta(days=365)
            if random.choice([True, False])
            else None
        ),
        "monthly_fee": round(random.uniform(20, 150), 2),
        "subscription_status": random.choice(
            ["Active", "Cancelled", "Expired"]
        ),
        "created_at": datetime.now()
    }

    subscriptions.append(subscription)

df = pd.DataFrame(subscriptions)

df.to_csv(
    "datasets/subscriptions/subscriptions.csv",
    index=False
)

print("Subscription data generated successfully!")
print("Total records:", len(df))
print(df.head())

print("\n--- DATA QUALITY CHECKS ---")
print("Duplicate subscription IDs:",
      df["subscription_id"].duplicated().sum())

print("Missing customer IDs:",
      df["customer_id"].isnull().sum())

print("Unique customer IDs:",
      df["customer_id"].nunique())