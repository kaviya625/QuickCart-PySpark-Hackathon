"""
QuickCart - Data Integration and Join Tests

Purpose:
Validate customer joins, product joins,
unmatched records and one-row-per-order integration.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .appName("QuickCartJoinTests")
        .master("local[2]")
        .getOrCreate()
    )

    yield spark
    spark.stop()


@pytest.fixture
def sample_orders(spark):
    data = [
        ("ORD001", "C001", "P001", 2),
        ("ORD002", "C002", "P002", 1),
        ("ORD003", "C003", "P003", 3),
    ]

    return spark.createDataFrame(
        data,
        ["order_id", "customer_id", "product_id", "quantity"]
    )


@pytest.fixture
def sample_customers(spark):
    data = [
        ("C001", "Customer A"),
        ("C002", "Customer B"),
    ]

    return spark.createDataFrame(
        data,
        ["customer_id", "customer_name"]
    )


@pytest.fixture
def sample_products(spark):
    data = [
        ("P001", "Laptop"),
        ("P002", "Mobile"),
        ("P003", "Keyboard"),
    ]

    return spark.createDataFrame(
        data,
        ["product_id", "product_name"]
    )


def test_customer_left_join(
    sample_orders,
    sample_customers
):
    result = sample_orders.join(
        sample_customers,
        on="customer_id",
        how="left"
    )

    assert result.count() == 3


def test_unmatched_customer_detection(
    sample_orders,
    sample_customers
):
    result = sample_orders.join(
        sample_customers,
        on="customer_id",
        how="left"
    )

    unmatched = result.filter(
        F.col("customer_name").isNull()
    )

    assert unmatched.count() == 1


def test_product_join(
    sample_orders,
    sample_products
):
    result = sample_orders.join(
        sample_products,
        on="product_id",
        how="left"
    )

    assert result.count() == 3

    unmatched = result.filter(
        F.col("product_name").isNull()
    )

    assert unmatched.count() == 0


def test_join_preserves_order_count(
    sample_orders,
    sample_customers,
    sample_products
):
    result = (
        sample_orders
        .join(sample_customers, "customer_id", "left")
        .join(sample_products, "product_id", "left")
    )

    assert result.count() == sample_orders.count()


def test_payment_aggregation_prevents_row_multiplication(spark):
    orders = spark.createDataFrame(
        [
            ("ORD001", 200.0),
            ("ORD002", 150.0),
        ],
        ["order_id", "net_sales"]
    )

    payments = spark.createDataFrame(
        [
            ("ORD001", 100.0),
            ("ORD001", 100.0),
            ("ORD002", 150.0),
        ],
        ["order_id", "payment_amount"]
    )

    payment_summary = (
        payments.groupBy("order_id")
        .agg(
            F.sum("payment_amount").alias("total_payment")
        )
    )

    result = orders.join(
        payment_summary,
        on="order_id",
        how="left"
    )

    assert result.count() == orders.count()

    actual = {
        row["order_id"]: row["total_payment"]
        for row in result.collect()
    }

    assert actual["ORD001"] == 200.0
    assert actual["ORD002"] == 150.0


def test_missing_payment_is_retained(spark):
    orders = spark.createDataFrame(
        [
            ("ORD001", 200.0),
            ("ORD002", 150.0),
        ],
        ["order_id", "net_sales"]
    )

    payments = spark.createDataFrame(
        [
            ("ORD001", 200.0),
        ],
        ["order_id", "payment_amount"]
    )

    result = orders.join(
        payments,
        on="order_id",
        how="left"
    )

    missing = result.filter(
        F.col("payment_amount").isNull()
    )

    assert result.count() == 2
    assert missing.count() == 1
