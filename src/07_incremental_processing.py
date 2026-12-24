
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number
from pyspark.sql.window import Window
import os
import csv

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("QuickCart_Incremental_Processing")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Dataset primary keys
datasets = {
    "customers": "customer_id",
    "orders": "order_id",
    "payments": "payment_id",
    "deliveries": "delivery_id"
}

os.makedirs("data/incremental", exist_ok=True)


# 3. Find files automatically
def find_file(folder, dataset):

    if not os.path.isdir(folder):
        return None

    exact_path = os.path.join(folder, dataset + ".csv")

    if os.path.exists(exact_path):
        return exact_path

    for filename in os.listdir(folder):
        if (
            filename.lower().startswith(dataset.lower() + " (")
            and filename.lower().endswith(".csv")
        ):
            return os.path.join(folder, filename)

    return None


# 4. Read CSV as strings to avoid type mismatch
def read_csv(path):

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(path)
    )


# 5. Save DataFrame using Python CSV writer
def save_csv(df, path):

    with open(
        path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)
        writer.writerow(df.columns)

        for row in df.toLocalIterator():
            writer.writerow([
                "" if value is None else value
                for value in row
            ])


# 6. Process datasets
for name, primary_key in datasets.items():

    print("\nProcessing:", name)

    batch1_path = find_file("data/batch1", name)
    batch2_path = find_file("data/batch2", name)

    if not batch1_path:
        print("Batch 1 file not found. Skipping.")
        continue

    if not batch2_path:
        print("Batch 2 file not found. Skipping.")
        continue

    print("Batch 1 file:", batch1_path)
    print("Batch 2 file:", batch2_path)

    batch1 = read_csv(batch1_path)
    batch2 = read_csv(batch2_path)

    if primary_key not in batch1.columns:
        raise ValueError(
            f"{primary_key} missing in Batch 1 {name}"
        )

    if primary_key not in batch2.columns:
        raise ValueError(
            f"{primary_key} missing in Batch 2 {name}"
        )

    # Add source priority
    batch1 = batch1.withColumn("_priority", lit(1))
    batch2 = batch2.withColumn("_priority", lit(2))

    # Combine even when columns differ
    combined = batch1.unionByName(
        batch2,
        allowMissingColumns=True
    )

    combined_count = combined.count()

    # Remove records with missing primary keys
    combined = combined.filter(
        col(primary_key).isNotNull()
        & (col(primary_key) != "")
    )

    # Batch 2 takes priority for duplicate keys
    dedup_window = Window.partitionBy(
        primary_key
    ).orderBy(
        col("_priority").desc()
    )

    final_df = (
        combined
        .withColumn(
            "_row_number",
            row_number().over(dedup_window)
        )
        .filter(col("_row_number") == 1)
        .drop("_priority", "_row_number")
    )

    final_count = final_df.count()

    # Save output
    output_path = f"data/incremental/{name}.csv"

    save_csv(final_df, output_path)

    print("--------------------------------")
    print("Dataset:", name)
    print("Batch 1 rows:", batch1.count())
    print("Batch 2 rows:", batch2.count())
    print("Combined rows:", combined_count)
    print("Final unique rows:", final_count)
    print("Columns:", final_df.columns)
    print("Saved:", output_path)
    print("--------------------------------")


# 7. Copy shared product master from Batch 1
products_path = find_file("data/batch1", "products")

if products_path:

    products = read_csv(products_path)

    save_csv(
        products,
        "data/incremental/products.csv"
    )

    print("\nShared product master copied.")


# 8. Stop Spark
spark.stop()

print("\nINCREMENTAL PROCESSING COMPLETED SUCCESSFULLY!")
