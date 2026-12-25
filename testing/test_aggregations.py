"""
QuickCart - Aggregation Tests

Purpose:
Validate sales calculations and business aggregations
using small PySpark sample DataFrames.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .appName("QuickCartAggregationTests")
        .master("local[2]")
        .getOrCreate()
    )

    yield spark
    spark.stop()


def test_gross_amount_calculation(spark):
    data = [
        ("ORD001", 2, 100.0, 10.0),
        ("ORD002", 3, 50.0, 5.0),
    ]

    columns = [
        "order_id",
        "quantity",
        "unit_price",
        "discount"
    ]

    df = spark.createDataFrame(data, columns)

    result = (
        df.withColumn(
            "gross_amount",
            F.col("quantity") * F.col("unit_price")
        )
    )

    actual = [
        row["gross_amount"]
        for row in result.orderBy("order_id").collect()
    ]

    assert actual == [200.0, 150.0]


def test_net_sales_calculation(spark):
    data = [
        ("ORD001", 2, 100.0, 10.0),
        ("ORD002", 3, 50.0, 5.0),
    ]

    columns = [
        "order_id",
        "quantity",
        "unit_price",
        "discount"
    ]

    df = spark.createDataFrame(data, columns)

    result = (
        df.withColumn(
            "gross_amount",
            F.col("quantity") * F.col("unit_price")
        )
        .withColumn(
            "net_sales",
            F.col("gross_amount") - F.col("discount")
        )
    )

    actual = [
        row["net_sales"]
        for row in result.orderBy("order_id").collect()
    ]

    assert actual == [190.0, 145.0]


def test_total_revenue_aggregation(spark):
    data = [
        ("ORD001", 100.0),
        ("ORD002", 200.0),
        ("ORD003", 150.0),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "net_sales"]
    )

    result = df.agg(
        F.sum("net_sales").alias("total_revenue")
    )

    total = result.first()["total_revenue"]

    assert total == 450.0


def test_category_wise_revenue(spark):
    data = [
        ("Electronics", 200.0),
        ("Electronics", 300.0),
        ("Clothing", 150.0),
    ]

    df = spark.createDataFrame(
        data,
        ["category", "net_sales"]
    )

    result = (
        df.groupBy("category")
        .agg(F.sum("net_sales").alias("total_revenue"))
    )

    actual = {
        row["category"]: row["total_revenue"]
        for row in result.collect()
    }

    assert actual["Electronics"] == 500.0
    assert actual["Clothing"] == 150.0


def test_daily_revenue(spark):
    data = [
        ("2026-10-01", 100.0),
        ("2026-10-01", 200.0),
        ("2026-10-02", 150.0),
    ]

    df = spark.createDataFrame(
        data,
        ["order_date", "net_sales"]
    )

    result = (
        df.groupBy("order_date")
        .agg(F.sum("net_sales").alias("daily_revenue"))
    )

    actual = {
        row["order_date"]: row["daily_revenue"]
        for row in result.collect()
    }

    assert actual["2026-10-01"] == 300.0
    assert actual["2026-10-02"] == 150.0
