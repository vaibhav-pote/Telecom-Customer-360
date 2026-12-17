
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SILVER_PATH = "data_lake/silver_spark"
GOLD_PATH = "data_lake/gold_spark/customer_360"

print("=" * 50)
print("CUSTOMER 360 BUILD - PYSPARK")
print("=" * 50)

spark = (
    SparkSession.builder
    .appName("TelecomCustomer360")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


try:
    # 1. Read all five Silver datasets
    customers = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{SILVER_PATH}/customers")
    )

    subscriptions = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{SILVER_PATH}/subscriptions")
    )

    billing = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{SILVER_PATH}/billing")
    )

    usage = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{SILVER_PATH}/usage")
    )

    support = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{SILVER_PATH}/support")
    )

    print("\nAll Silver datasets loaded successfully.")

    # 2. Aggregate subscriptions
    subscription_summary = (
        subscriptions
        .groupBy("customer_id")
        .agg(
            F.count("subscription_id").alias("total_subscriptions"),
            F.sum(
                F.when(F.col("subscription_status") == "Active", 1)
                .otherwise(0)
            ).alias("active_subscriptions")
        )
    )

    # 3. Aggregate billing
    billing_summary = (
        billing
        .groupBy("customer_id")
        .agg(
            F.count("bill_id").alias("total_bills"),
            F.sum("bill_amount").alias("total_billed_amount")
        )
    )

    # 4. Aggregate usage
    usage_summary = (
        usage
        .groupBy("customer_id")
        .agg(
            F.sum("data_usage_gb").alias("total_data_usage_gb"),
            F.sum("call_minutes").alias("total_call_minutes"),
            F.sum("sms_count").alias("total_sms")
        )
    )

    # 5. Aggregate support tickets
    support_summary = (
        support
        .groupBy("customer_id")
        .agg(
            F.count("ticket_id").alias("total_support_tickets")
        )
    )

    # 6. Join all aggregates to customer master
    customer_360 = (
        customers
        .join(subscription_summary, "customer_id", "left")
        .join(billing_summary, "customer_id", "left")
        .join(usage_summary, "customer_id", "left")
        .join(support_summary, "customer_id", "left")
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

    customer_360 = customer_360.fillna(
        0,
        subset=aggregate_columns
    )

    # 8. Validate one row per customer
    total_customers = customer_360.count()

    unique_customers = (
        customer_360
        .select("customer_id")
        .distinct()
        .count()
    )

    missing_customer_ids = (
        customer_360
        .filter(F.col("customer_id").isNull())
        .count()
    )

    if total_customers != unique_customers:
        raise ValueError("Duplicate customers found in Customer 360!")

    if missing_customer_ids > 0:
        raise ValueError("Missing customer IDs found!")

    # 9. Write Gold dataset
    (
        customer_360
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(GOLD_PATH)
    )

    print("\n" + "=" * 50)
    print("CUSTOMER 360 RESULTS")
    print("=" * 50)

    print(f"Total customers: {total_customers}")
    print(f"Total columns: {len(customer_360.columns)}")
    print(f"Unique customers: {unique_customers}")
    print(f"Missing customer IDs: {missing_customer_ids}")

    print("\nSample Customer 360 records:")
    customer_360.show(5, truncate=False)

    print("\nCustomer 360 PySpark job completed successfully!")

finally:
    spark.stop()
