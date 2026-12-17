from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("TelecomCustomer360")
    .master("local[*]")
    .getOrCreate()
)

print("Spark Version:", spark.version)
print("Spark Session Started Successfully!")

data = [
    (1, "Customer A", 499),
    (2, "Customer B", 799),
    (3, "Customer C", 999)
]

columns = ["customer_id", "customer_name", "monthly_charge"]

df = spark.createDataFrame(data, columns)

df.show()

spark.stop()