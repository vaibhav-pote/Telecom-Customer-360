
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CUSTOMER_FILE = (
    PROJECT_ROOT
    / "datasets"
    / "test_data"
    / "customers_with_issues.csv"
)

SUBSCRIPTION_FILE = (
    PROJECT_ROOT
    / "datasets"
    / "test_data"
    / "subscriptions_with_invalid_reference.csv"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data_lake"
    / "test_runs"
    / "dq_subscription_test"
)

SILVER_PATH = OUTPUT_PATH / "silver"
QUARANTINE_PATH = OUTPUT_PATH / "quarantine"


# --------------------------------------------------
# 2. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SubscriptionReferentialIntegrityTest")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # --------------------------------------------------
    # 3. READ TEST DATA
    # --------------------------------------------------

    customers = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(CUSTOMER_FILE))
    )

    subscriptions = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(SUBSCRIPTION_FILE))
    )

    # --------------------------------------------------
    # 4. GET VALID CUSTOMER IDs
    # --------------------------------------------------

    valid_customer_ids = (
        customers
        .filter(
            F.col("customer_id").isNotNull()
            & (F.trim(F.col("customer_id")) != "")
        )
        .select("customer_id")
        .distinct()
    )

    # --------------------------------------------------
    # 5. FIND INVALID REFERENCES
    # --------------------------------------------------

    invalid_references = (
        subscriptions.alias("source")
        .join(
            valid_customer_ids.alias("valid"),
            F.col("source.customer_id")
            == F.col("valid.customer_id"),
            "left_anti"
        )
        .withColumn(
            "rejection_reason",
            F.lit("INVALID_CUSTOMER_REFERENCE")
        )
    )

    # --------------------------------------------------
    # 6. KEEP VALID SUBSCRIPTIONS
    # --------------------------------------------------

    valid_subscriptions = (
        subscriptions.alias("source")
        .join(
            valid_customer_ids.alias("valid"),
            F.col("source.customer_id")
            == F.col("valid.customer_id"),
            "left_semi"
        )
    )

    # --------------------------------------------------
    # 7. WRITE SILVER AND QUARANTINE
    # --------------------------------------------------

    valid_subscriptions.write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(str(SILVER_PATH))

    invalid_references.write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(str(QUARANTINE_PATH))

    # --------------------------------------------------
    # 8. VALIDATION REPORT
    # --------------------------------------------------

    bronze_count = subscriptions.count()
    silver_count = valid_subscriptions.count()
    quarantine_count = invalid_references.count()

    reconciliation = (
        bronze_count
        == silver_count + quarantine_count
    )

    print("\n===== REFERENTIAL INTEGRITY REPORT =====")
    print(f"Bronze subscriptions: {bronze_count}")
    print(f"Silver subscriptions: {silver_count}")
    print(f"Invalid references: {quarantine_count}")
    print(f"Quarantine records: {quarantine_count}")
    print(f"Reconciliation passed: {reconciliation}")

    print("\n===== INVALID RECORDS =====")

    invalid_references.select(
        "subscription_id",
        "customer_id",
        "rejection_reason"
    ).show(truncate=False)

    # --------------------------------------------------
    # 9. AUTOMATED ASSERTIONS
    # --------------------------------------------------

    if invalid_references.count() != 1:
        raise AssertionError(
            "Expected exactly one invalid customer reference."
        )

    if silver_count != 1000:
        raise AssertionError(
            "Expected 1,000 valid subscriptions."
        )

    if not reconciliation:
        raise ValueError("Reconciliation failed!")

    print("\nALL REFERENTIAL INTEGRITY TESTS PASSED")

finally:
    spark.stop()
