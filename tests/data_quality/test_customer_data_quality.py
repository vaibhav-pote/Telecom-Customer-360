
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_FILE = (
    PROJECT_ROOT
    / "datasets"
    / "test_data"
    / "customers_with_issues.csv"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data_lake"
    / "test_runs"
    / "dq_customer_test"
)

SILVER_PATH = OUTPUT_PATH / "silver"
QUARANTINE_PATH = OUTPUT_PATH / "quarantine"


# --------------------------------------------------
# 2. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("CustomerDataQualityTest")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # --------------------------------------------------
    # 3. READ TEST DATA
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
    # 4. IDENTIFY MISSING CUSTOMER IDs
    # --------------------------------------------------

    missing_ids = (
        bronze_df
        .filter(
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == "")
        )
        .withColumn(
            "rejection_reason",
            F.lit("MISSING_PRIMARY_KEY")
        )
    )

    valid_ids = bronze_df.filter(
        F.col("customer_id").isNotNull()
        & (F.trim(F.col("customer_id")) != "")
    )

    # --------------------------------------------------
    # 5. IDENTIFY DUPLICATE CUSTOMER IDs
    # --------------------------------------------------

    window_spec = (
        Window
        .partitionBy("customer_id")
        .orderBy(
            F.col("created_at").desc_nulls_last()
        )
    )

    ranked_df = valid_ids.withColumn(
        "row_number",
        F.row_number().over(window_spec)
    )

    silver_df = (
        ranked_df
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    duplicate_records = (
        ranked_df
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

    quarantine_df = missing_ids.unionByName(
        duplicate_records
    )

    # --------------------------------------------------
    # 7. WRITE TEST OUTPUTS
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
    # 8. VALIDATION REPORT
    # --------------------------------------------------

    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    missing_count = missing_ids.count()
    duplicate_count = duplicate_records.count()

    reconciliation = (
        bronze_count
        == silver_count + quarantine_count
    )

    print("\n========== DATA QUALITY REPORT ==========")
    print(f"Bronze records: {bronze_count}")
    print(f"Missing IDs: {missing_count}")
    print(f"Duplicate records quarantined: {duplicate_count}")
    print(f"Silver records: {silver_count}")
    print(f"Quarantine records: {quarantine_count}")
    print(f"Reconciliation passed: {reconciliation}")

    if not reconciliation:
        raise ValueError("Reconciliation failed!")

    if missing_count != 1 or duplicate_count != 1:
        raise AssertionError("Unexpected data-quality test results!")

    print("\nALL DATA QUALITY TESTS PASSED")

finally:
    spark.stop()
