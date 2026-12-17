
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, trim, row_number, lit

BASE = Path(__file__).resolve().parents[2]

SOURCE = (
    BASE / "data_lake" / "test_runs" /
    "dq_usage_pk_test" / "input" / "usage_test.csv"
)

OUTPUT = BASE / "data_lake" / "test_runs" / "dq_usage_pk_test"

spark = (
    SparkSession.builder
    .appName("UsagePrimaryKeyValidation")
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

    # Identify missing usage IDs
    missing = bronze.filter(
        col("usage_id").isNull() |
        (trim(col("usage_id")) == "")
    ).withColumn(
        "rejection_reason", lit("MISSING_PRIMARY_KEY")
    )

    valid_keys = bronze.filter(
        col("usage_id").isNotNull() &
        (trim(col("usage_id")) != "")
    )

    # Identify duplicate usage IDs
    window = Window.partitionBy("usage_id").orderBy(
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

    print("\n===== USAGE PRIMARY KEY REPORT =====")
    print(f"Bronze records: {bronze_count}")
    print(f"Missing usage IDs: {missing_count}")
    print(f"Duplicate records quarantined: {duplicate_count}")
    print(f"Silver records: {silver_count}")
    print(f"Quarantine records: {quarantine_count}")
    print(f"Reconciliation passed: {reconciliation}")

    print("\n===== QUARANTINED RECORDS =====")
    quarantine.select(
        "usage_id", "customer_id", "rejection_reason"
    ).show(truncate=False)

    assert bronze_count == 1002
    assert missing_count == 1
    assert duplicate_count == 1
    assert silver_count == 1000
    assert quarantine_count == 2
    assert reconciliation

    print("\nALL USAGE PRIMARY KEY TESTS PASSED")

finally:
    spark.stop()
