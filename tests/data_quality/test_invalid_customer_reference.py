
import pandas as pd
from pathlib import Path

# Input datasets
SUBSCRIPTION_FILE = Path(
    "datasets/test_data/subscriptions_with_invalid_reference.csv"
)

CUSTOMER_FILE = Path(
    "datasets/customers/customers.csv"
)

# Output folders
SILVER_PATH = Path("datasets/test_data/silver")
QUARANTINE_PATH = Path("datasets/test_data/quarantine")

SILVER_PATH.mkdir(parents=True, exist_ok=True)
QUARANTINE_PATH.mkdir(parents=True, exist_ok=True)

print("========== CUSTOMER REFERENCE VALIDATION ==========")

# Read datasets
subscriptions = pd.read_csv(SUBSCRIPTION_FILE)
customers = pd.read_csv(CUSTOMER_FILE)

# Create valid customer ID set
valid_customer_ids = set(
    customers["customer_id"].dropna()
)

# Identify invalid customer references
invalid_reference = subscriptions[
    ~subscriptions["customer_id"].isin(valid_customer_ids)
].copy()

invalid_reference["rejection_reason"] = (
    "Invalid customer_id reference"
)

# Keep valid subscriptions
valid_subscriptions = subscriptions[
    subscriptions["customer_id"].isin(valid_customer_ids)
].copy()

# Save Silver output
valid_subscriptions.to_csv(
    SILVER_PATH / "subscriptions.csv",
    index=False
)

# Save quarantined output
invalid_reference.to_csv(
    QUARANTINE_PATH / "subscriptions_invalid.csv",
    index=False
)

# Display results
print("\nTotal input records:", len(subscriptions))
print("Valid subscriptions:", len(valid_subscriptions))
print("Quarantined subscriptions:", len(invalid_reference))

print("\nRejected records:")
print(
    invalid_reference[
        ["subscription_id", "customer_id", "rejection_reason"]
    ].to_string(index=False)
)

# Assertions
assert len(subscriptions) == 1001
assert len(valid_subscriptions) == 1000
assert len(invalid_reference) == 1
assert invalid_reference.iloc[0]["customer_id"] == "CUST99999"

print("\nAll reference validation tests passed!")
