
import pandas as pd
import random
from faker import Faker
from datetime import datetime

fake = Faker()
Faker.seed(42)
random.seed(42)

customers = pd.read_csv("datasets/customers/customers.csv")

issues = [
    "Network Issue",
    "Slow Internet",
    "Billing Complaint",
    "Call Drop",
    "SIM Issue",
    "Poor Customer Service"
]

priorities = ["Low", "Medium", "High", "Critical"]

statuses = ["Open", "In Progress", "Resolved", "Closed"]

support_records = []

for i, customer_id in enumerate(customers["customer_id"], start=1):

    support = {
        "ticket_id": f"TKT{i:05d}",
        "customer_id": customer_id,
        "issue_type": random.choice(issues),
        "priority": random.choice(priorities),
        "ticket_status": random.choice(statuses),
        "description": fake.sentence(),
        "created_date": fake.date_between(
            start_date="-1y",
            end_date="today"
        ),
        "created_at": datetime.now()
    }

    support_records.append(support)

df = pd.DataFrame(support_records)

df.to_csv(
    "datasets/support/support.csv",
    index=False
)

print("Support data generated successfully!")
print("Total records:", len(df))
print(df.head())

print("\n--- DATA QUALITY CHECKS ---")
print("Duplicate ticket IDs:",
      df["ticket_id"].duplicated().sum())

print("Missing customer IDs:",
      df["customer_id"].isnull().sum())

print("Unique customer IDs:",
      df["customer_id"].nunique())
