"""
QuickCart - Data Quality Tests

Purpose:
Validate null handling, duplicate detection,
invalid numerical values and malformed dates.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .appName("QuickCartDataQualityTests")
        .master("local[2]")
        .getOrCreate()
    )

    yield spark
    spark.stop()


def test_null_value_detection(spark):
    data = [
        ("ORD001", "C001"),
        ("ORD002", None),
        ("ORD003", "C003"),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "customer_id"]
    )

    invalid = df.filter(
        F.col("customer_id").isNull()
    )

    assert invalid.count() == 1


def test_duplicate_detection(spark):
    data = [
        ("ORD001", "P001"),
        ("ORD002", "P002"),
        ("ORD001", "P001"),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "product_id"]
    )

    duplicates = (
        df.groupBy("order_id", "product_id")
        .count()
        .filter(F.col("count") > 1)
    )

    assert duplicates.count() == 1


def test_duplicate_removal(spark):
    data = [
        ("ORD001", "P001"),
        ("ORD002", "P002"),
        ("ORD001", "P001"),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "product_id"]
    )

    cleaned = df.dropDuplicates(
        ["order_id", "product_id"]
    )

    assert cleaned.count() == 2


def test_invalid_quantity_detection(spark):
    data = [
        ("ORD001", 2),
        ("ORD002", 0),
        ("ORD003", -1),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "quantity"]
    )

    invalid = df.filter(
        F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    )

    assert invalid.count() == 2


def test_invalid_unit_price_detection(spark):
    data = [
        ("ORD001", 100.0),
        ("ORD002", 0.0),
        ("ORD003", -50.0),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "unit_price"]
    )

    invalid = df.filter(
        F.col("unit_price").isNull()
        | (F.col("unit_price") <= 0)
    )

    assert invalid.count() == 2


def test_invalid_discount_detection(spark):
    data = [
        ("ORD001", 200.0, 20.0),
        ("ORD002", 150.0, -10.0),
        ("ORD003", 100.0, 120.0),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "gross_amount", "discount"]
    )

    invalid = df.filter(
        F.col("discount").isNull()
        | (F.col("discount") < 0)
        | (F.col("discount") > F.col("gross_amount"))
    )

    assert invalid.count() == 2


def test_malformed_date_detection(spark):
    data = [
        ("ORD001", "2026-10-01"),
        ("ORD002", "invalid-date"),
        ("ORD003", "2026-10-15"),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "order_date"]
    )

    parsed = df.withColumn(
        "parsed_date",
        F.to_date("order_date", "yyyy-MM-dd")
    )

    invalid_dates = parsed.filter(
        F.col("parsed_date").isNull()
    )

    assert invalid_dates.count() == 1


def test_clean_and_rejected_record_separation(spark):
    data = [
        ("ORD001", 2, 100.0),
        ("ORD002", 0, 150.0),
        ("ORD003", 3, 200.0),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "quantity", "unit_price"]
    )

    clean = df.filter(
        (F.col("quantity") > 0)
        & (F.col("unit_price") > 0)
    )

    rejected = df.filter(
        (F.col("quantity") <= 0)
        | (F.col("unit_price") <= 0)
    )

    assert clean.count() == 2
    assert rejected.count() == 1

    assert clean.count() + rejected.count() == df.count()
