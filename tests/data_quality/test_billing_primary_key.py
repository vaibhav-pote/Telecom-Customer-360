
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, trim, row_number, lit, when
)

BASE = Path(__file__).resolve().parents[2]

SOURCE = (
    BASE / "data_lake" / "test_runs" /
    "dq_billing_pk_test" / "input" / "billing_test.csv"
)

OUTPUT = BASE / "data_lake" / "test_runs" / "dq_billing_pk_test"

spark = (
    SparkSession.builder
    .appName("BillingPrimaryKeyValidation")
    .master("local[*]")
    .getOrCreate()
)

try:
    bronze = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(SOURCE))
    )

    bronze_count = bronze.count()

    # Identify missing primary keys
    missing = bronze.filter(
        col("bill_id").isNull() |
        (trim(col("bill_id")) == "")
    ).withColumn(
        "rejection_reason", lit("MISSING_PRIMARY_KEY")
    )

    valid_keys = bronze.filter(
        col("bill_id").isNotNull() &
        (trim(col("bill_id")) != "")
    )

    # Detect duplicate billing IDs
    window = Window.partitionBy("bill_id").orderBy(
        col("created_at").desc_nulls_last()
    )

    ranked = valid_keys.withColumn(
        "row_num", row_number().over(window)
    )

    silver = ranked.filter(
        col("row_num") == 1
    ).drop("row_num")

    duplicates = ranked.filter(
        col("row_num") > 1
    ).drop("row_num").withColumn(
        "rejection_reason", lit("DUPLICATE_PRIMARY_KEY")
    )

    quarantine = missing.unionByName(
        duplicates, allowMissingColumns=True
    )

    missing_count = missing.count()
    duplicate_count = duplicates.count()
    silver_count = silver.count()
    quarantine_count = quarantine.count()

    reconciliation = (
        bronze_count == silver_count + quarantine_count
    )

    # Write isolated test outputs
    silver.write.mode("overwrite").option(
        "header", True
    ).csv(str(OUTPUT / "silver"))

    quarantine.write.mode("overwrite").option(
        "header", True
    ).csv(str(OUTPUT / "quarantine"))

    print("\n===== BILLING PRIMARY KEY REPORT =====")
    print(f"Bronze records: {bronze_count}")
    print(f"Missing bill IDs: {missing_count}")
    print(f"Duplicate records quarantined: {duplicate_count}")
    print(f"Silver records: {silver_count}")
    print(f"Quarantine records: {quarantine_count}")
    print(f"Reconciliation passed: {reconciliation}")

    print("\n===== QUARANTINED RECORDS =====")
    quarantine.select(
        "bill_id", "customer_id", "rejection_reason"
    ).show(truncate=False)

    assert bronze_count == 1002
    assert missing_count == 1
    assert duplicate_count == 1
    assert silver_count == 1000
    assert quarantine_count == 2
    assert reconciliation

    print("\nALL BILLING PRIMARY KEY TESTS PASSED")

finally:
    spark.stop()
