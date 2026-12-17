
import pandas as pd
from pathlib import Path

GOLD_PATH = Path("data_lake/gold")

df = pd.read_csv(GOLD_PATH / "customer_360.csv")

print("========== TELECOM CHURN ANALYSIS ==========")

# 1. Overall churn rate
total_customers = len(df)
churned_customers = (df["churned"] == 1).sum()

churn_rate = (churned_customers / total_customers) * 100

print(f"\nTotal customers: {total_customers}")
print(f"Churned customers: {churned_customers}")
print(f"Overall churn rate: {churn_rate:.2f}%")

# 2. Churn by country
country_churn = df.groupby("country").agg(
    total_customers=("customer_id", "count"),
    churned_customers=("churned", "sum")
).reset_index()

country_churn["churn_rate"] = (
    country_churn["churned_customers"]
    / country_churn["total_customers"] * 100
)

country_churn = country_churn.sort_values(
    "churn_rate", ascending=False
)

print("\n========== CHURN BY COUNTRY ==========")
print(country_churn.to_string(index=False))

# 3. Churn by plan
plan_churn = df.groupby("plan_type").agg(
    total_customers=("customer_id", "count"),
    churned_customers=("churned", "sum")
).reset_index()

plan_churn["churn_rate"] = (
    plan_churn["churned_customers"]
    / plan_churn["total_customers"] * 100
)

plan_churn = plan_churn.sort_values(
    "churn_rate", ascending=False
)

print("\n========== CHURN BY PLAN ==========")
print(plan_churn.to_string(index=False))

# 4. Average monthly charge of churned customers
avg_charge = df.loc[
    df["churned"] == 1, "monthly_charge"
].mean()

print(
    f"\nAverage monthly charge of churned customers: "
    f"{avg_charge:.2f}"
)

# 5. Average support tickets
avg_tickets = df.loc[
    df["churned"] == 1, "total_support_tickets"
].mean()

print(
    f"Average support tickets for churned customers: "
    f"{avg_tickets:.2f}"
)

# Save analysis results
country_churn.to_csv(
    GOLD_PATH / "churn_by_country.csv", index=False
)

plan_churn.to_csv(
    GOLD_PATH / "churn_by_plan.csv", index=False
)

print("\nChurn analysis completed successfully!")
