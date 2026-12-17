
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CUSTOMER_360_PATH = "data_lake/gold_spark/customer_360"
GOLD_PATH = "data_lake/gold_spark"

print("=" * 50)
print("TELECOM CHURN ANALYSIS - PYSPARK")
print("=" * 50)

spark = (
    SparkSession.builder
    .appName("TelecomChurnAnalysis")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # 1. Read Customer 360 Gold dataset
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(CUSTOMER_360_PATH)
    )

    print("\nCustomer 360 dataset loaded successfully.")

    # 2. Overall churn rate
    total_customers = df.count()

    churned_customers = (
        df.filter(F.col("churned") == 1).count()
    )

    churn_rate = (
        churned_customers / total_customers * 100
        if total_customers > 0 else 0
    )

    print("\n========== OVERALL CHURN ==========")
    print(f"Total customers: {total_customers}")
    print(f"Churned customers: {churned_customers}")
    print(f"Overall churn rate: {churn_rate:.2f}%")

    # 3. Churn by country
    country_churn = (
        df.groupBy("country")
        .agg(
            F.count("customer_id").alias("total_customers"),
            F.sum("churned").alias("churned_customers")
        )
        .withColumn(
            "churn_rate",
            F.round(
                F.col("churned_customers")
                / F.col("total_customers") * 100,
                2
            )
        )
        .orderBy(F.desc("churn_rate"))
    )

    print("\n========== CHURN BY COUNTRY ==========")
    country_churn.show(truncate=False)

    # 4. Churn by plan
    plan_churn = (
        df.groupBy("plan_type")
        .agg(
            F.count("customer_id").alias("total_customers"),
            F.sum("churned").alias("churned_customers")
        )
        .withColumn(
            "churn_rate",
            F.round(
                F.col("churned_customers")
                / F.col("total_customers") * 100,
                2
            )
        )
        .orderBy(F.desc("churn_rate"))
    )

    print("\n========== CHURN BY PLAN ==========")
    plan_churn.show(truncate=False)

    # 5. Average monthly charge of churned customers
    avg_charge = (
        df.filter(F.col("churned") == 1)
        .agg(F.avg("monthly_charge").alias("avg_charge"))
        .first()["avg_charge"]
    )

    print(
        "\nAverage monthly charge of churned customers: "
        f"{avg_charge:.2f}"
    )

    # 6. Average support tickets for churned customers
    avg_tickets = (
        df.filter(F.col("churned") == 1)
        .agg(
            F.avg("total_support_tickets").alias("avg_tickets")
        )
        .first()["avg_tickets"]
    )

    print(
        "Average support tickets for churned customers: "
        f"{avg_tickets:.2f}"
    )

    # 7. Save churn analysis outputs
    (
        country_churn.write
        .mode("overwrite")
        .option("header", True)
        .csv(f"{GOLD_PATH}/churn_by_country")
    )

    (
        plan_churn.write
        .mode("overwrite")
        .option("header", True)
        .csv(f"{GOLD_PATH}/churn_by_plan")
    )

    print("\nChurn analysis PySpark job completed successfully!")

finally:
    spark.stop()
