
import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()
Faker.seed(42)
random.seed(42)

customers = pd.read_csv("datasets/customers/customers.csv")

billing_records = []

for i, customer_id in enumerate(customers["customer_id"], start=1):

    bill_date = fake.date_between(
        start_date="-1y",
        end_date="today"
    )

    amount = round(random.uniform(20, 150), 2)

    billing = {
        "bill_id": f"BILL{i:05d}",
        "customer_id": customer_id,
        "bill_date": bill_date,
        "due_date": bill_date + timedelta(days=30),
        "bill_amount": amount,
        "payment_status": random.choice(
            ["Paid", "Pending", "Overdue"]
        ),
        "payment_method": random.choice(
            ["Credit Card", "Debit Card", "Bank Transfer"]
        ),
        "created_at": datetime.now()
    }

    billing_records.append(billing)

df = pd.DataFrame(billing_records)

df.to_csv(
    "datasets/billing/billing.csv",
    index=False
)

print("Billing data generated successfully!")
print("Total records:", len(df))
print(df.head())

print("\n--- DATA QUALITY CHECKS ---")
print("Duplicate bill IDs:",
      df["bill_id"].duplicated().sum())

print("Missing customer IDs:",
      df["customer_id"].isnull().sum())

print("Unique customer IDs:",
      df["customer_id"].nunique())
