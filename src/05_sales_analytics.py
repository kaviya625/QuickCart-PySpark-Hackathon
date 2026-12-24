
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    expr,
    coalesce,
    lit,
    sum as spark_sum,
    count,
    date_format
)

import csv
import os

# =====================================================
# 1. CREATE SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("QuickCart Sales Analytics")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========================================")
print("QUICKCART SALES ANALYTICS STARTED")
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
    # 3. SAFE NUMERIC CONVERSION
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
    # 4. HANDLE MULTIPLE DATE FORMATS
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

    # Create month column
    df = df.withColumn(
        "month",
        date_format(col("order_date"), "yyyy-MM")
    )

    invalid_dates = df.filter(
        col("order_date").isNull()
    ).count()

    print("Rows with invalid or missing dates:", invalid_dates)

    # =================================================
    # 5. CALCULATE GROSS AND NET SALES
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
    # 6. DAILY SALES ANALYSIS
    # =================================================

    daily_sales = (
        df.filter(col("order_date").isNotNull())
        .groupBy("order_date")
        .agg(
            spark_sum("gross_sales").alias("gross_sales"),
            spark_sum("net_sales").alias("net_sales"),
            count("order_id").alias("total_orders")
        )
        .orderBy("order_date")
    )

    # =================================================
    # 7. MONTHLY SALES ANALYSIS
    # =================================================

    monthly_sales = (
        df.filter(col("month").isNotNull())
        .groupBy("month")
        .agg(
            spark_sum("gross_sales").alias("gross_sales"),
            spark_sum("net_sales").alias("net_sales"),
            count("order_id").alias("total_orders")
        )
        .orderBy("month")
    )

    # =================================================
    # 8. CATEGORY-WISE SALES
    # =================================================

    category_sales = (
        df.groupBy("category")
        .agg(
            spark_sum("net_sales").alias("total_sales"),
            count("order_id").alias("total_orders")
        )
        .orderBy(col("total_sales").desc())
    )

    # =================================================
    # 9. CHANNEL-WISE SALES
    # =================================================

    channel_sales = (
        df.groupBy("channel")
        .agg(
            spark_sum("net_sales").alias("total_sales"),
            count("order_id").alias("total_orders")
        )
        .orderBy(col("total_sales").desc())
    )

    # =================================================
    # 10. CUSTOMER LIFETIME SPEND
    # =================================================

    customer_lifetime_spend = (
        df.groupBy("customer_id", "customer_name")
        .agg(
            spark_sum("net_sales").alias("lifetime_spend"),
            count("order_id").alias("total_orders")
        )
        .orderBy(col("lifetime_spend").desc())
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

    # Export all reports

    export_csv(
        daily_sales,
        "daily_sales.csv"
    )

    export_csv(
        monthly_sales,
        "monthly_sales.csv"
    )

    export_csv(
        category_sales,
        "category_sales.csv"
    )

    export_csv(
        channel_sales,
        "channel_sales.csv"
    )

    export_csv(
        customer_lifetime_spend,
        "customer_lifetime_spend.csv"
    )

    # =================================================
    # 12. DISPLAY ANALYTICS SUMMARY
    # =================================================

    print("\n========== ANALYTICS SUMMARY ==========")

    print("Daily sales records:", daily_sales.count())

    print("Monthly sales records:", monthly_sales.count())

    print("Category records:", category_sales.count())

    print("Channel records:", channel_sales.count())

    print(
        "Customer records:",
        customer_lifetime_spend.count()
    )

    print("\nTOP 5 CATEGORIES BY SALES")

    category_sales.show(5, truncate=False)

    print("\nTOP 5 CUSTOMERS BY LIFETIME SPEND")

    customer_lifetime_spend.show(
        5,
        truncate=False
    )

    print("\n========================================")
    print("SALES ANALYTICS COMPLETED SUCCESSFULLY!")
    print("========================================")

finally:

    spark.stop()

