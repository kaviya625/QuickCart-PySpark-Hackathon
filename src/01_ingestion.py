
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("QuickCart_Ingestion")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def load_dataset(batch, filename):
    path = f"data/{batch}/{filename}.csv"

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(path)
    )

    print(f"\n{batch}/{filename}.csv loaded successfully")
    print("Columns:", df.columns)
    print("Rows:", df.count())

    return df


# BATCH 1
customers_b1 = load_dataset("batch1", "customers")
orders_b1 = load_dataset("batch1", "orders")
products = load_dataset("batch1", "products")
payments_b1 = load_dataset("batch1", "payments")
deliveries_b1 = load_dataset("batch1", "deliveries")

# BATCH 2
customers_b2 = load_dataset("batch2", "customers")
orders_b2 = load_dataset("batch2", "orders")
payments_b2 = load_dataset("batch2", "payments")
deliveries_b2 = load_dataset("batch2", "deliveries")

print("\nBATCH 1 AND BATCH 2 INGESTION COMPLETED!")
print("Products master reused from Batch 1.")

spark.stop()
