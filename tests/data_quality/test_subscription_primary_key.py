
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_FILE = (
    PROJECT_ROOT
    / "data_lake"
    / "test_runs"
    / "dq_subscription_pk_test"
    / "input"
    / "subscriptions_test.csv"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data_lake"
    / "test_runs"
    / "dq_subscription_pk_test"
)

SILVER_PATH = OUTPUT_PATH / "silver"
QUARANTINE_PATH = OUTPUT_PATH / "quarantine"


# --------------------------------------------------
# 2. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SubscriptionPrimaryKeyValidation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # --------------------------------------------------
    # 3. READ BRONZE DATA
    # --------------------------------------------------

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(SOURCE_FILE)

    bronze_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(SOURCE_FILE))
    )

    bronze_count = bronze_df.count()

    # --------------------------------------------------
    # 4. IDENTIFY MISSING PRIMARY KEYS
    # --------------------------------------------------

    missing_keys = (
        bronze_df
        .filter(
            F.col("subscription_id").isNull()
            | (F.trim(F.col("subscription_id")) == "")
        )
        .withColumn(
            "rejection_reason",
            F.lit("MISSING_PRIMARY_KEY")
        )
    )

    valid_key_records = bronze_df.filter(
        F.col("subscription_id").isNotNull()
        & (F.trim(F.col("subscription_id")) != "")
    )

    # --------------------------------------------------
    # 5. IDENTIFY DUPLICATE PRIMARY KEYS
    # --------------------------------------------------

    window_spec = (
        Window
        .partitionBy("subscription_id")
        .orderBy(
            F.col("created_at").desc_nulls_last()
        )
    )

    ranked_records = valid_key_records.withColumn(
        "row_number",
        F.row_number().over(window_spec)
    )

    silver_df = (
        ranked_records
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    duplicate_records = (
        ranked_records
        .filter(F.col("row_number") > 1)
        .drop("row_number")
        .withColumn(
            "rejection_reason",
            F.lit("DUPLICATE_PRIMARY_KEY")
        )
    )

    # --------------------------------------------------
    # 6. COMBINE QUARANTINE RECORDS
    # --------------------------------------------------

    quarantine_df = missing_keys.unionByName(
        duplicate_records
    )

    # --------------------------------------------------
    # 7. WRITE SILVER AND QUARANTINE
    # --------------------------------------------------

    silver_df.write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(str(SILVER_PATH))

    quarantine_df.write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(str(QUARANTINE_PATH))

    # --------------------------------------------------
    # 8. DATA QUALITY REPORT
    # --------------------------------------------------

    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    missing_count = missing_keys.count()
    duplicate_count = duplicate_records.count()

    reconciliation = (
        bronze_count
        == silver_count + quarantine_count
    )

    print("\n===== SUBSCRIPTION PRIMARY KEY REPORT =====")
    print(f"Bronze records: {bronze_count}")
    print(f"Missing subscription IDs: {missing_count}")
    print(f"Duplicate records quarantined: {duplicate_count}")
    print(f"Silver records: {silver_count}")
    print(f"Quarantine records: {quarantine_count}")
    print(f"Reconciliation passed: {reconciliation}")

    print("\n===== QUARANTINED RECORDS =====")

    quarantine_df.select(
        "subscription_id",
        "customer_id",
        "rejection_reason"
    ).show(truncate=False)

    # --------------------------------------------------
    # 9. AUTOMATED TEST ASSERTIONS
    # --------------------------------------------------

    if bronze_count != 1003:
        raise AssertionError("Expected 1,003 Bronze records.")

    if missing_count != 1:
        raise AssertionError("Expected one missing subscription ID.")

    if duplicate_count != 1:
        raise AssertionError("Expected one duplicate record quarantined.")

    if silver_count != 1001:
        raise AssertionError("Expected 1,001 Silver records.")

    if quarantine_count != 2:
        raise AssertionError("Expected two quarantine records.")

    if not reconciliation:
        raise ValueError("Record reconciliation failed.")

    print("\nALL SUBSCRIPTION PRIMARY KEY TESTS PASSED")

finally:
    spark.stop()
