
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    max as spark_max,
    broadcast,
    expr
)
import os
import time

# 1. Create optimized Spark session
spark = (
    SparkSession.builder
    .appName("QuickCart_Performance_Optimization")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\nQUICKCART PERFORMANCE OPTIMIZATION")
print("----------------------------------")

# 2. Read datasets
base = "data/cleaned/"

def read_dataset(name):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(base + name + ".csv")
    )

customers = read_dataset("customers")
orders = read_dataset("orders")
products = read_dataset("products")
payments = read_dataset("payments")
deliveries = read_dataset("deliveries")

# 3. Remove duplicate dimension keys
customers = customers.dropDuplicates(["customer_id"])
products = products.dropDuplicates(["product_id"])

# Rename city to avoid duplicate column names
if "city" in customers.columns:
    customers = customers.withColumnRenamed(
        "city", "customer_city"
    )

# 4. Safely convert payment amount
# Invalid values such as 'abc' become NULL
payments = payments.withColumn(
    "payment_amount_numeric",
    expr("try_cast(payment_amount AS DOUBLE)")
)

invalid_payments = payments.filter(
    col("payment_amount").isNotNull()
    & col("payment_amount_numeric").isNull()
).count()

print("\nInvalid payment amounts:", invalid_payments)

# 5. Aggregate payment data
payment_summary = payments.groupBy("order_id").agg(
    spark_sum("payment_amount_numeric").alias("total_payment"),
    count("payment_id").alias("payment_count")
)

# 6. Aggregate delivery data
delivery_summary = deliveries.groupBy("order_id").agg(
    spark_max("delivery_date").alias("delivery_date")
)

# 7. Standard join
start_time = time.perf_counter()

normal_join = (
    orders
    .join(customers, "customer_id", "left")
    .join(products, "product_id", "left")
    .join(payment_summary, "order_id", "left")
    .join(delivery_summary, "order_id", "left")
)

normal_count = normal_join.count()

normal_time = time.perf_counter() - start_time

print("\nSTANDARD JOIN")
print("Rows:", normal_count)
print("Execution time:", round(normal_time, 3), "seconds")

# 8. Optimized broadcast joins
start_time = time.perf_counter()

optimized_join = (
    orders
    .join(broadcast(customers), "customer_id", "left")
    .join(broadcast(products), "product_id", "left")
    .join(payment_summary, "order_id", "left")
    .join(delivery_summary, "order_id", "left")
)

# 9. Cache optimized dataset
optimized_join.cache()

optimized_count = optimized_join.count()

optimized_time = time.perf_counter() - start_time

print("\nOPTIMIZED JOIN")
print("Rows:", optimized_count)
print("Execution time:", round(optimized_time, 3), "seconds")

# 10. Validate row counts
print("\nROW COUNT VALIDATION")

print("Standard join:", normal_count)
print("Optimized join:", optimized_count)

if normal_count == optimized_count:
    print("SUCCESS: Row counts match!")
else:
    print("WARNING: Row counts differ!")

# 11. Explain execution plan
print("\nOPTIMIZED EXECUTION PLAN")

optimized_join.explain(mode="formatted")

# 12. Cache performance test
start_time = time.perf_counter()

cached_count = optimized_join.count()

cache_time = time.perf_counter() - start_time

print("\nCACHE PERFORMANCE")
print("Cached rows:", cached_count)
print("Cached execution time:", round(cache_time, 3), "seconds")

# 13. Save performance report
os.makedirs("output/reports", exist_ok=True)

report_path = "output/reports/performance_report.txt"

with open(report_path, "w", encoding="utf-8") as file:

    file.write("QUICKCART PERFORMANCE REPORT\n")
    file.write("============================\n\n")

    file.write(f"Standard join rows: {normal_count}\n")
    file.write(f"Optimized join rows: {optimized_count}\n")

    file.write(f"Standard join time: {normal_time:.3f} seconds\n")
    file.write(f"Optimized join time: {optimized_time:.3f} seconds\n")
    file.write(f"Cached query time: {cache_time:.3f} seconds\n")

    file.write(f"Invalid payment amounts: {invalid_payments}\n")

    file.write(
        f"Row counts match: {normal_count == optimized_count}\n"
    )

    file.write("\nOptimization techniques:\n")
    file.write("1. Broadcast joins\n")
    file.write("2. DataFrame caching\n")
    file.write("3. Adaptive Query Execution\n")
    file.write("4. Shuffle partition configuration\n")
    file.write("5. Execution plan analysis\n")
    file.write("6. Safe numeric conversion\n")

# 14. Release cached data
optimized_join.unpersist()

spark.stop()

print("\nPerformance report saved:", report_path)
print("\nPERFORMANCE OPTIMIZATION COMPLETED SUCCESSFULLY!")
