
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    max as spark_max,
    first
)
from pyspark.sql.types import NumericType
import os
import csv

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("QuickCart_Data_Joins")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Read cleaned datasets
base = "data/cleaned/"

def read_dataset(name):
    path = base + name + ".csv"

    if not os.path.exists(path):
        raise FileNotFoundError(f"Dataset not found: {path}")

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )

customers = read_dataset("customers")
orders = read_dataset("orders")
products = read_dataset("products")
payments = read_dataset("payments")
deliveries = read_dataset("deliveries")

# 3. Display dataset columns
print("\nCUSTOMER COLUMNS:", customers.columns)
print("ORDER COLUMNS:", orders.columns)
print("PRODUCT COLUMNS:", products.columns)
print("PAYMENT COLUMNS:", payments.columns)
print("DELIVERY COLUMNS:", deliveries.columns)

# 4. Validate required columns
required = {
    "customers": (customers, ["customer_id"]),
    "orders": (orders, ["order_id", "customer_id"]),
    "products": (products, ["product_id"]),
    "payments": (payments, ["order_id", "payment_id"]),
    "deliveries": (deliveries, ["order_id"])
}

for name, (df, columns) in required.items():
    missing = [c for c in columns if c not in df.columns]

    if missing:
        raise ValueError(
            f"{name} is missing required columns: {missing}"
        )

# 5. Keep only one row per customer and product
# This prevents dimension duplicates from multiplying order rows.
customers = customers.dropDuplicates(["customer_id"])
products = products.dropDuplicates(["product_id"])

# 6. Aggregate payments to one row per order
if "amount" in payments.columns:
    payment_summary = payments.groupBy("order_id").agg(
        spark_sum(col("amount")).alias("total_payment"),
        count("payment_id").alias("payment_count")
    )
else:
    payment_summary = payments.groupBy("order_id").agg(
        count("payment_id").alias("payment_count")
    )

# 7. Aggregate deliveries to one row per order
delivery_columns = ["order_id"]

if "delivery_status" in deliveries.columns:
    delivery_columns.append("delivery_status")

if "delivery_date" in deliveries.columns:
    delivery_columns.append("delivery_date")

delivery_summary = deliveries.groupBy("order_id").agg(
    *[
        first(col(c), ignorenulls=True).alias(c)
        for c in delivery_columns[1:]
    ]
)

# 8. Join orders with customers
joined = orders.join(
    customers,
    on="customer_id",
    how="left"
)

# 9. Join products if orders contain product_id
if "product_id" in joined.columns:

    product_columns = [
        c for c in products.columns
        if c == "product_id" or c not in joined.columns
    ]

    joined = joined.join(
        products.select(*product_columns),
        on="product_id",
        how="left"
    )

else:
    print(
        "\nNOTE: orders has no product_id column. "
        "Product join skipped."
    )

# 10. Join payment summary
joined = joined.join(
    payment_summary,
    on="order_id",
    how="left"
)

# 11. Join delivery summary
joined = joined.join(
    delivery_summary,
    on="order_id",
    how="left"
)

# 12. Display joined dataset
print("\nJOINED DATASET")
print("Total rows:", joined.count())
print("Total columns:", len(joined.columns))
print("Columns:", joined.columns)

joined.show(10, truncate=False)

# 13. Save result without Hadoop file writer
os.makedirs("output/reports", exist_ok=True)

output_path = "output/reports/quickcart_joined.csv"

with open(
    output_path,
    "w",
    newline="",
    encoding="utf-8"
) as file:

    writer = csv.writer(file)

    writer.writerow(joined.columns)

    for row in joined.toLocalIterator():
        writer.writerow([
            "" if value is None else value
            for value in row
        ])

print("\nJoined dataset saved:", output_path)

# 14. Check row counts
print("\nJOIN VALIDATION")
print("Original orders:", orders.count())
print("Joined records:", joined.count())

spark.stop()

print("\nDATA JOINING COMPLETED SUCCESSFULLY!")
