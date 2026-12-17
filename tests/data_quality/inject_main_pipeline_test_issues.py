
import pandas as pd
from pathlib import Path

BRONZE_TEST_PATH = Path("datasets/test_data/bronze")

# Load test customers
customers = pd.read_csv(BRONZE_TEST_PATH / "customers.csv")

print("Original customer records:", len(customers))

# Create one duplicate customer
duplicate_customer = customers.iloc[[0]].copy()

# Create one customer with a missing ID
missing_id_customer = customers.iloc[[1]].copy()
missing_id_customer["customer_id"] = None

# Add both records
customers_test = pd.concat(
    [customers, duplicate_customer, missing_id_customer],
    ignore_index=True
)

customers_test.to_csv(
    BRONZE_TEST_PATH / "customers.csv",
    index=False
)

# Load test subscriptions
subscriptions = pd.read_csv(
    BRONZE_TEST_PATH / "subscriptions.csv"
)

print("Original subscription records:", len(subscriptions))

# Create one subscription with an invalid customer reference
invalid_subscription = subscriptions.iloc[[0]].copy()
invalid_subscription["subscription_id"] = "SUB99999"
invalid_subscription["customer_id"] = "CUST99999"

subscriptions_test = pd.concat(
    [subscriptions, invalid_subscription],
    ignore_index=True
)

subscriptions_test.to_csv(
    BRONZE_TEST_PATH / "subscriptions.csv",
    index=False
)

print("\nTest issues injected successfully!")
print("Customer test records:", len(customers_test))
print("Duplicate customer IDs:",
      customers_test["customer_id"].duplicated().sum())
print("Missing customer IDs:",
      customers_test["customer_id"].isna().sum())
print("Subscription test records:", len(subscriptions_test))
print("Invalid customer reference: CUST99999")
