
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    expr,
    coalesce,
    lit,
    sum as spark_sum,
    count,
    dense_rank,
    row_number,
    date_format
)
from pyspark.sql.window import Window

import csv
import os

# =====================================================
# 1. CREATE SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("QuickCart Window Functions")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========================================")
print("QUICKCART WINDOW FUNCTIONS STARTED")
print("========================================")

try:

    # =================================================
    # 2. READ JOINED DATA
    # =================================================

    input_file = "output/reports/quickcart_joined.csv"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(input_file)
    )

    print("Total joined records:", df.count())

    # =================================================
    # 3. CONVERT NUMERIC COLUMNS
    # =================================================

    df = (
        df.withColumn(
            "quantity",
            expr("try_cast(quantity AS DOUBLE)")
        )
        .withColumn(
            "unit_price",
            expr("try_cast(unit_price AS DOUBLE)")
        )
        .withColumn(
            "discount",
            expr("try_cast(discount AS DOUBLE)")
        )
    )

    df = (
        df.withColumn(
            "quantity",
            coalesce(col("quantity"), lit(0.0))
        )
        .withColumn(
            "unit_price",
            coalesce(col("unit_price"), lit(0.0))
        )
        .withColumn(
            "discount",
            coalesce(col("discount"), lit(0.0))
        )
    )

    # =================================================
    # 4. HANDLE DATE FORMATS
    # =================================================

    df = df.withColumn(
        "order_date",
        coalesce(
            expr(
                "try_to_timestamp(order_date, 'dd-MMM-yyyy')"
            ),
            expr(
                "try_to_timestamp(order_date, 'yyyy-MM-dd')"
            ),
            expr(
                "try_to_timestamp(order_date, 'dd-MM-yyyy')"
            )
        ).cast("date")
    )

    # =================================================
    # 5. HANDLE DUPLICATE CITY COLUMNS
    # =================================================

    # The joined CSV contains city8 and city11
    # city11 is preferred; city8 is the fallback.

    df = df.withColumn(
        "analysis_city",
        coalesce(col("city11"), col("city8"))
    )

    # =================================================
    # 6. CALCULATE SALES
    # =================================================

    df = df.withColumn(
        "gross_sales",
        col("quantity") * col("unit_price")
    )

    df = df.withColumn(
        "net_sales",
        col("gross_sales") - col("discount")
    )

    # =================================================
    # 7. TOP 10 PRODUCTS BY CATEGORY
    # =================================================

    product_sales = (
        df.groupBy(
            "category",
            "product_id",
            "product_name"
        )
        .agg(
            spark_sum("quantity").alias("total_quantity"),
            spark_sum("net_sales").alias("total_sales")
        )
    )

    product_window = (
        Window
        .partitionBy("category")
        .orderBy(col("total_sales").desc())
    )

    top_products = (
        product_sales
        .withColumn(
            "rank",
            dense_rank().over(product_window)
        )
        .filter(col("rank") <= 10)
        .orderBy("category", "rank")
    )

    # =================================================
    # 8. TOP 10 CUSTOMERS BY CITY
    # =================================================

    customer_sales = (
        df.groupBy(
            "analysis_city",
            "customer_id",
            "customer_name"
        )
        .agg(
            spark_sum("net_sales").alias("total_spend"),
            count("order_id").alias("total_orders")
        )
    )

    customer_window = (
        Window
        .partitionBy("analysis_city")
        .orderBy(col("total_spend").desc())
    )

    top_customers = (
        customer_sales
        .withColumn(
            "rank",
            dense_rank().over(customer_window)
        )
        .filter(col("rank") <= 10)
        .orderBy("analysis_city", "rank")
    )

    # =================================================
    # 9. RUNNING DAILY REVENUE
    # =================================================

    daily_revenue = (
        df.filter(col("order_date").isNotNull())
        .groupBy("order_date")
        .agg(
            spark_sum("net_sales").alias("daily_revenue")
        )
    )

    running_window = (
        Window
        .orderBy("order_date")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    running_revenue = (
        daily_revenue
        .withColumn(
            "running_total_revenue",
            spark_sum("daily_revenue").over(running_window)
        )
        .orderBy("order_date")
    )

    # =================================================
    # 10. LATEST ORDER PER CUSTOMER
    # =================================================

    valid_orders = df.filter(
        col("order_date").isNotNull()
    )

    latest_window = (
        Window
        .partitionBy("customer_id")
        .orderBy(
            col("order_date").desc(),
            col("order_id").desc()
        )
    )

    latest_orders = (
        valid_orders
        .withColumn(
            "row_num",
            row_number().over(latest_window)
        )
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    # =================================================
    # 11. EXPORT CSV REPORTS
    # =================================================

    output_dir = "output/reports"
    os.makedirs(output_dir, exist_ok=True)

    def export_csv(dataframe, filename):

        output_path = os.path.join(
            output_dir,
            filename
        )

        with open(
            output_path,
            "w",
            newline="",
            encoding="utf-8-sig"
        ) as file:

            writer = csv.writer(file)

            writer.writerow(dataframe.columns)

            for row in dataframe.toLocalIterator():

                writer.writerow([
                    value.isoformat()
                    if hasattr(value, "isoformat")
                    else value
                    for value in row
                ])

        print("Successfully saved:", output_path)

    export_csv(
        top_products,
        "top_products_by_category.csv"
    )

    export_csv(
        top_customers,
        "top_customers_by_city.csv"
    )

    export_csv(
        running_revenue,
        "running_daily_revenue.csv"
    )

    export_csv(
        latest_orders,
        "latest_customer_orders.csv"
    )

    # =================================================
    # 12. DISPLAY SUMMARY
    # =================================================

    print("\n========== WINDOW FUNCTION SUMMARY ==========")

    print("Top products records:", top_products.count())

    print("Top customers records:", top_customers.count())

    print("Running revenue records:", running_revenue.count())

    print("Latest customer orders:", latest_orders.count())

    print("\nTOP PRODUCTS BY CATEGORY")
    top_products.show(10, truncate=False)

    print("\nTOP CUSTOMERS BY CITY")
    top_customers.show(10, truncate=False)

    print("\nLATEST CUSTOMER ORDERS")
    latest_orders.show(5, truncate=False)

    print("\n========================================")
    print("WINDOW FUNCTIONS COMPLETED SUCCESSFULLY!")
    print("========================================")

finally:
    spark.stop()
