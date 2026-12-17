
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_PATH = PROJECT_ROOT / "data_lake" / "aws_bronze"
SILVER_PATH = PROJECT_ROOT / "data_lake" / "silver_spark"
QUARANTINE_PATH = PROJECT_ROOT / "data_lake" / "quarantine_spark"


# Dataset name and primary key
DATASETS = {
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "billing": "bill_id",
    "usage": "usage_id",
    "support": "ticket_id"
}


# --------------------------------------------------
# 2. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("TelecomCustomer360_BronzeToSilver")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# 3. PRIMARY KEY VALIDATION
# --------------------------------------------------

def validate_primary_key(df, primary_key):

    # Records with missing primary keys
    missing_keys = (
        df.filter(
            F.col(primary_key).isNull()
            | (F.trim(F.col(primary_key).cast("string")) == "")
        )
        .withColumn(
            "rejection_reason",
            F.lit("MISSING_PRIMARY_KEY")
        )
    )

    # Records with non-missing primary keys
    valid_key_records = df.filter(
        F.col(primary_key).isNotNull()
        & (F.trim(F.col(primary_key).cast("string")) != "")
    )

    # Keep the latest record for each primary key
    window_spec = (
        Window
        .partitionBy(primary_key)
        .orderBy(
            F.col("created_at").desc_nulls_last(),
            F.monotonically_increasing_id().desc()
        )
    )

    ranked_records = valid_key_records.withColumn(
        "row_number",
        F.row_number().over(window_spec)
    )

    # Latest record is retained
    valid_records = (
        ranked_records
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    # Older duplicate records are quarantined
    duplicate_records = (
        ranked_records
        .filter(F.col("row_number") > 1)
        .drop("row_number")
        .withColumn(
            "rejection_reason",
            F.lit("DUPLICATE_PRIMARY_KEY")
        )
    )

    quarantine_records = missing_keys.unionByName(
        duplicate_records
    )

    return valid_records, quarantine_records


# --------------------------------------------------
# 4. PROCESS ALL DATASETS
# --------------------------------------------------

def main():

    print("\n======================================")
    print("BRONZE TO SILVER - PYSPARK")
    print("======================================")

    # Read all Bronze datasets
    bronze_data = {}

    for dataset in DATASETS:

        file_path = (
            BRONZE_PATH
            / dataset
            / f"{dataset}.csv"
        )

        if not file_path.exists():
            raise FileNotFoundError(
                f"Dataset not found: {file_path}"
            )

        bronze_data[dataset] = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(file_path))
        )

    # Validate Customers first
    clean_customers, customer_quarantine = (
        validate_primary_key(
            bronze_data["customers"],
            "customer_id"
        )
    )

    # Use valid customer IDs for child-table validation
    valid_customer_ids = (
        clean_customers
        .select("customer_id")
        .distinct()
    )

    silver_data = {
        "customers": clean_customers
    }

    quarantine_data = {
        "customers": customer_quarantine
    }

    # Process remaining datasets
    for dataset, primary_key in DATASETS.items():

        if dataset == "customers":
            continue

        clean_records, pk_quarantine = (
            validate_primary_key(
                bronze_data[dataset],
                primary_key
            )
        )

        # Find records whose customer_id is invalid
        invalid_references = (
            clean_records.alias("source")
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

        # Keep only records with valid customer references
        valid_records = (
            clean_records.alias("source")
            .join(
                valid_customer_ids.alias("valid"),
                F.col("source.customer_id")
                == F.col("valid.customer_id"),
                "left_semi"
            )
        )

        # Combine all rejected records
        all_quarantine = pk_quarantine.unionByName(
            invalid_references
        )

        silver_data[dataset] = valid_records
        quarantine_data[dataset] = all_quarantine

    # --------------------------------------------------
    # 5. WRITE SILVER AND QUARANTINE OUTPUTS
    # --------------------------------------------------

    print("\nWriting Silver and Quarantine datasets...")

    for dataset in DATASETS:

        silver_output = SILVER_PATH / dataset
        quarantine_output = QUARANTINE_PATH / dataset

        silver_data[dataset].write \
            .mode("overwrite") \
            .option("header", True) \
            .csv(str(silver_output))

        quarantine_data[dataset].write \
            .mode("overwrite") \
            .option("header", True) \
            .csv(str(quarantine_output))

    # --------------------------------------------------
    # 6. RECONCILIATION
    # --------------------------------------------------

    print("\n======================================")
    print("DATA QUALITY RECONCILIATION")
    print("======================================")

    total_bronze = 0
    total_silver = 0
    total_quarantine = 0

    for dataset in DATASETS:

        bronze_count = bronze_data[dataset].count()
        silver_count = silver_data[dataset].count()
        quarantine_count = quarantine_data[dataset].count()

        total_bronze += bronze_count
        total_silver += silver_count
        total_quarantine += quarantine_count

        reconciliation = (
            bronze_count
            == silver_count + quarantine_count
        )

        print(f"\nDataset: {dataset}")
        print(f"Bronze records: {bronze_count}")
        print(f"Silver records: {silver_count}")
        print(f"Quarantined records: {quarantine_count}")
        print(f"Reconciliation passed: {reconciliation}")

        if not reconciliation:
            raise ValueError(
                f"Reconciliation failed for {dataset}"
            )

    print("\n======================================")
    print("FINAL RECONCILIATION")
    print("======================================")

    print(f"Total Bronze: {total_bronze}")
    print(f"Total Silver: {total_silver}")
    print(f"Total Quarantine: {total_quarantine}")

    print(
        "Overall reconciliation:",
        total_bronze == total_silver + total_quarantine
    )

    print("\nPYSPARK BRONZE TO SILVER COMPLETED SUCCESSFULLY")


# --------------------------------------------------
# 7. EXECUTION
# --------------------------------------------------

try:
    main()

finally:
    spark.stop()
