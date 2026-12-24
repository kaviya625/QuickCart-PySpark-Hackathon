
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, trim, sum as spark_sum
)
import os
import csv

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("QuickCart_Data_Validation")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Dataset primary keys
datasets = {
    "customers": "customer_id",
    "orders": "order_id",
    "products": "product_id",
    "payments": "payment_id",
    "deliveries": "delivery_id"
}

os.makedirs("output/quality_reports", exist_ok=True)

# 3. Store validation results
quality_results = []

# 4. Validate each dataset
for name, primary_key in datasets.items():

    print(f"\nValidating {name}...")

    path = f"data/cleaned/{name}.csv"

    if not os.path.exists(path):
        print("File not found. Skipping:", path)
        continue

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )

    total_rows = df.count()

    if primary_key not in df.columns:
        print("Primary key missing from dataset!")
        continue

    # Count null values across all columns
    null_counts = df.select([
        spark_sum(
            when(
                col(c).isNull() | (trim(col(c).cast("string")) == ""),
                1
            ).otherwise(0)
        ).alias(c)
        for c in df.columns
    ]).first().asDict()

    total_nulls = sum(
        int(value or 0) for value in null_counts.values()
    )

    # Check duplicate primary keys
    duplicate_keys = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    # Check missing primary keys
    missing_keys = df.filter(
        col(primary_key).isNull()
        | (trim(col(primary_key).cast("string")) == "")
    ).count()

    # Check negative numeric values
    negative_values = 0

    for field in df.schema.fields:
        if field.dataType.typeName() in ("integer", "long", "double", "float"):
            negative_values += df.filter(
                col(field.name) < 0
            ).count()

    # Validation status
    if duplicate_keys == 0 and missing_keys == 0:
        status = "PASS"
    else:
        status = "CHECK"

    result = {
        "dataset": name,
        "total_rows": total_rows,
        "total_null_values": total_nulls,
        "duplicate_primary_keys": duplicate_keys,
        "missing_primary_keys": missing_keys,
        "negative_numeric_values": negative_values,
        "validation_status": status
    }

    quality_results.append(result)

    print("--------------------------------")
    print("Dataset:", name)
    print("Total rows:", total_rows)
    print("Null values:", total_nulls)
    print("Duplicate primary keys:", duplicate_keys)
    print("Missing primary keys:", missing_keys)
    print("Negative numeric values:", negative_values)
    print("Status:", status)
    print("--------------------------------")

# 5. Save quality report using Python CSV
report_path = "output/quality_reports/data_quality_report.csv"

with open(report_path, "w", newline="", encoding="utf-8") as file:

    if quality_results:
        writer = csv.DictWriter(
            file,
            fieldnames=quality_results[0].keys()
        )

        writer.writeheader()
        writer.writerows(quality_results)

# 6. Stop Spark
spark.stop()

print("\nDATA VALIDATION COMPLETED!")
print("Quality report saved at:", report_path)
