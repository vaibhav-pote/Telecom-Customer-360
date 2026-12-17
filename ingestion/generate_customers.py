import pandas as pd
import random
from faker import Faker
from datetime import datetime

# Initialize Faker
fake = Faker()
Faker.seed(42)
random.seed(42)

# Sample telecom business values
countries = ["Germany", "France", "Spain", "Italy", "Netherlands"]
plans = ["Basic", "Standard", "Premium"]
statuses = ["Active", "Inactive", "Suspended"]

customers = []

# Generate 1,000 synthetic customer records
for i in range(1, 1001):

    customer = {
        "customer_id": f"CUST{i:05d}",
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "country": random.choice(countries),
        "signup_date": fake.date_between(
            start_date="-5y",
            end_date="today"
        ),
        "plan_type": random.choice(plans),
        "monthly_charge": round(random.uniform(20, 150), 2),
        "status": random.choice(statuses),
        "churned": random.choice([0, 1]),
        "created_at": datetime.now()
    }

    customers.append(customer)

# Convert records into a DataFrame
df = pd.DataFrame(customers)

# Save CSV in datasets/customers
output_path = "datasets/customers/customers.csv"
df.to_csv(output_path, index=False)

print("Customer data generated successfully!")
print("Total records:", len(df))
print("Saved file:", output_path)

# Display first five records
print(df.head())

# Data quality checks

print("\n--- DATA QUALITY CHECKS ---")

print("Total rows:", len(df))

print("Duplicate customer IDs:",
      df["customer_id"].duplicated().sum())

print("Missing values:")
print(df.isnull().sum())

print("Unique customer IDs:",
      df["customer_id"].nunique())

print("Churn distribution:")
print(df["churned"].value_counts())