
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when
from pyspark.sql.types import StringType
import os
import csv

# Create Spark session
spark = (
    SparkSession.builder
    .appName("QuickCart_Data_Cleaning")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Dataset names and primary keys
datasets = {
    "customers": "customer_id",
    "orders": "order_id",
    "products": "product_id",
    "payments": "payment_id",
    "deliveries": "delivery_id"
}

# Write Spark DataFrame using Python CSV writer.
# This avoids Spark/Hadoop output-file writing on Windows.
def save_dataframe(df, output_path):

    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)

        writer.writerow(df.columns)

        for row in df.toLocalIterator():
            writer.writerow([
                "" if value is None else value
                for value in row
            ])


def clean_dataset(name, key):

    print(f"\nCleaning {name}...")

    input_path = f"data/batch1/{name}.csv"

    if not os.path.exists(input_path):
        print(f"WARNING: {input_path} not found. Skipping.")
        return

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(input_path)
    )

    source_count = df.count()

    if key not in df.columns:
        raise ValueError(
            f"Missing primary key {key} in {name}. "
            f"Available columns: {df.columns}"
        )

    # Trim whitespace and convert blanks to NULL
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(
                field.name,
                when(trim(col(field.name)) == "", None)
                .otherwise(trim(col(field.name)))
            )

    # Separate valid and rejected rows
    rejected = df.filter(col(key).isNull())

    valid = df.filter(col(key).isNotNull())

    # Remove exact duplicate rows
    before_dedup = valid.count()

    valid = valid.dropDuplicates()

    after_dedup = valid.count()

    # Save output through Python CSV writer
    save_dataframe(
        valid,
        f"data/cleaned/{name}.csv"
    )

    save_dataframe(
        rejected,
        f"data/rejected/{name}.csv"
    )

    print("--------------------------------")
    print("Dataset:", name)
    print("Source records:", source_count)
    print("Duplicates removed:", before_dedup - after_dedup)
    print("Cleaned records:", after_dedup)
    print("Rejected records:", rejected.count())
    print("--------------------------------")


# Process Batch 1
for name, key in datasets.items():
    clean_dataset(name, key)

spark.stop()

print("\nBATCH 1 DATA CLEANING COMPLETED!")
