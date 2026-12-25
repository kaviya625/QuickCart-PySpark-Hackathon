# ISSUE 3 – JOIN ROW MULTIPLICATION IN PYSPARK

## 1. Issue Overview

**Issue Name:** Join Row Multiplication  
**Project:** QuickCart – Large-Scale Data Processing Using PySpark  
**Category:** Data Integration and Data Quality  
**Technology:** Apache Spark / PySpark

Join row multiplication occurs when joining two datasets produces more rows than expected because multiple matching records exist for the same join key.

This can lead to incorrect revenue calculations, duplicated order information and inaccurate business reports.

## 2. Scenario

QuickCart maintains separate datasets for:

- Orders
- Customers
- Products
- Payments
- Deliveries

Suppose an order has two payment records.

If the orders dataset contains one record for that order and the payments dataset contains two matching records, joining them directly produces two output rows.

If the order has three matching delivery records as well, joining both datasets directly can produce six rows for that order.

This may cause order revenue to be counted multiple times.

## 3. Symptoms

Possible symptoms include:

- Integrated row count is greater than expected.
- Order IDs appear multiple times unexpectedly.
- Revenue increases after joining datasets.
- Payment amounts are duplicated in reports.
- Delivery information produces repeated order rows.
- Power BI dashboard totals do not match the original sales calculations.

## 4. Possible Root Causes

1. Multiple payment records exist for one order.
2. Multiple delivery records exist for one order.
3. The join key is not unique in the secondary dataset.
4. Incorrect join columns are selected.
5. Many-to-many relationships are not handled correctly.
6. Datasets are joined before their required aggregation.

## 5. Investigation

### Step 1: Check duplicate order keys

```python
from pyspark.sql import functions as F

duplicate_orders = (
    orders_df
    .groupBy("order_id", "product_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_orders.show()
```

QuickCart uses `order_id + product_id` as the order-line business key.

### Step 2: Check payment records per order

```python
payment_counts = (
    payments_df
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)

payment_counts.show()
```

This identifies orders with multiple payment records.

### Step 3: Check delivery records per order

```python
delivery_counts = (
    deliveries_df
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)

delivery_counts.show()
```

This identifies orders with multiple delivery records.

### Step 4: Compare row counts before and after joining

```python
print("Orders before join:", orders_df.count())

joined_df = orders_df.join(
    payments_df,
    on="order_id",
    how="left"
)

print("Rows after join:", joined_df.count())
```

If the output count increases, investigate whether multiple matching payment records are expected or accidental.

An increased count is not automatically an error; it must be evaluated against the intended data grain.

## 6. Resolution Strategy

### Solution 1: Aggregate Payments Before Joining

If the required output is one row per order line, summarize payment records at the order level before joining.

```python
payment_summary = (
    payments_df
    .groupBy("order_id")
    .agg(
        F.sum("payment_amount").alias("total_payment")
    )
)
```

Join the summarized payment dataset:

```python
orders_with_payments = orders_df.join(
    payment_summary,
    on="order_id",
    how="left"
)
```

This prevents multiple payment records from multiplying order rows.

### Solution 2: Aggregate Deliveries Before Joining

If the business requirement is one delivery summary per order:

```python
delivery_summary = (
    deliveries_df
    .groupBy("order_id")
    .agg(
        F.max("delivery_date").alias("latest_delivery_date"),
        F.count("*").alias("delivery_record_count")
    )
)
```

Join the delivery summary:

```python
orders_with_delivery = orders_with_payments.join(
    delivery_summary,
    on="order_id",
    how="left"
)
```

Choose the delivery aggregation based on the actual business rules. For example, the latest delivery date should not automatically be treated as the delivered date if the records represent different delivery attempts.

### Solution 3: Validate the Customer and Product Keys

Customer and product master datasets should be checked for duplicate business keys before joining.

```python
duplicate_customers = (
    customers_df
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_products = (
    products_df
    .groupBy("product_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_customers.show()
duplicate_products.show()
```

Resolve duplicate master records using an explicit business rule rather than arbitrarily deleting records.

### Solution 4: Use the Correct Join Keys

For the order-line dataset, validate the business key:

```python
orders_df = orders_df.dropDuplicates(
    ["order_id", "product_id"]
)
```

Only use this operation after confirming that duplicate rows are genuinely invalid according to the project rules.

## 7. Prevention

- Define the grain of every dataset before joining.
- Identify primary and business keys.
- Check uniqueness of master data keys.
- Aggregate one-to-many datasets before joining when the output requires one row per order.
- Use the correct join columns.
- Preserve unmatched records using appropriate join types.
- Compare row counts before and after joins.
- Validate financial totals after integration.
- Avoid using `dropDuplicates()` as a substitute for understanding the business relationship.

## 8. Validation

After applying the resolution:

1. Compare the source order-line count with the integrated order-line count.
2. Check uniqueness of `order_id + product_id`.
3. Check that payment summaries are correct.
4. Check that delivery summaries follow the business rules.
5. Verify unmatched payment and delivery records.
6. Compare gross amount, discount and net sales before and after joining.
7. Confirm that no unexpected revenue multiplication has occurred.

Example:

```python
print(
    "Original order lines:",
    orders_df.count()
)

print(
    "Integrated order lines:",
    integrated_df.count()
)

duplicate_integrated = (
    integrated_df
    .groupBy("order_id", "product_id")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Duplicate integrated keys:",
    duplicate_integrated.count()
)
```

The integrated dataset should preserve the intended order-line grain.

## 9. Expected Outcome

The objective is to maintain correct order-level or order-line-level records while integrating payment and delivery information.

This prevents accidental duplication of sales values and improves the reliability of downstream SQL queries and Power BI dashboards.

Actual correctness must be confirmed using the executed join results and reconciliation checks.

## 10. Conclusion

Join row multiplication is an important data integration challenge in e-commerce data engineering.

By understanding dataset relationships, validating join keys, aggregating one-to-many datasets and checking output counts, QuickCart can maintain accurate integrated data.

**Issue Status:** Documented. Join correctness and financial reconciliation must be verified through actual pipeline execution.
