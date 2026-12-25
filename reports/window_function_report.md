# WINDOW FUNCTION ANALYSIS REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Advanced Analytics Using Window Functions
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

Window functions are advanced analytical functions
used to perform calculations across related rows
without collapsing the original records.

In QuickCart, Window functions are useful for
product ranking, customer ranking, running revenue
and identifying the latest customer transaction.

PySpark provides the Window specification through
pyspark.sql.window.Window.

## 2. Objective

The objectives are:

1. Rank products within product categories.
2. Rank customers within cities.
3. Calculate cumulative daily revenue.
4. Identify the latest order for every customer.
5. Understand partitionBy() and orderBy().
6. Validate analytical results.

## 3. Window Function Concepts

### 3.1 partitionBy()

partitionBy() divides the DataFrame into logical
groups.

Calculations are performed independently within
each group.

Example:

Window.partitionBy("category")

This creates a separate ranking group for every
product category.

### 3.2 orderBy()

orderBy() defines the order in which rows are
evaluated inside each partition.

Example:

.orderBy(col("net_sales").desc())

This places records with higher net sales first.

### 3.3 Ranking Functions

The project uses ranking functions such as:

- row_number()
- rank()
- dense_rank()

These functions provide different approaches
to handling tied values.

## 4. Implementation 1 – Top Products Within Each Category

Business requirement:

Identify the top 10 products based on net sales
within every product category.

Processing:

1. Aggregate order-line sales by product.
2. Join product details.
3. Partition by category.
4. Order by total net sales descending.
5. Apply a ranking function.
6. Select the top 10 products per category.

Concept:

Window.partitionBy("category").orderBy(
    col("total_net_sales").desc()
)

Output:

outputs/curated/top_products/

Business benefit:

QuickCart can identify the best-performing products
within each product category.

## 5. Implementation 2 – Top Customers Within Each City

Business requirement:

Identify the top 10 customers based on total spend
within every city.

Processing:

1. Calculate total net sales per customer.
2. Associate customer city information.
3. Partition by city.
4. Order by customer total spend descending.
5. Calculate customer ranking.
6. Select the top 10 customers per city.

Concept:

Window.partitionBy("city").orderBy(
    col("total_spend").desc()
)

Output:

outputs/curated/top_customers/

Business benefit:

The company can identify high-value customers
in different geographical locations.

## 6. Implementation 3 – Running Daily Revenue

Business requirement:

Calculate cumulative revenue over time.

Processing:

1. Aggregate sales by order date.
2. Sort records by order date.
3. Define a cumulative window.
4. Calculate the running total of net sales.

Concept:

Window.orderBy("order_date").rowsBetween(
    Window.unboundedPreceding,
    Window.currentRow
)

Calculation:

running_revenue =
SUM(net_sales) over the cumulative window

Business benefit:

Management can understand how revenue accumulates
throughout the reporting period.

## 7. Implementation 4 – Latest Customer Order

Business requirement:

Identify the most recent order for every customer.

Processing:

1. Use accepted order-line data.
2. Partition records by customer_id.
3. Sort by order_date descending.
4. Use a deterministic secondary ordering field
   when multiple orders share the same date.
5. Apply row_number().
6. Select the first row for each customer.

Concept:

Window.partitionBy("customer_id").orderBy(
    col("order_date").desc(),
    col("order_id").desc()
)

Business benefit:

The company can identify recent customer activity
and support customer engagement analysis.

## 8. Validation

Window outputs are validated by checking:

- Product rankings within each category.
- Customer rankings within each city.
- Running revenue against cumulative daily sales.
- Latest customer orders against sorted transactions.
- Duplicate ranking rows.
- Null grouping keys.

Ranking tie behaviour is documented so that the
selection of top 10 records is consistent.

## 9. Output Structure

outputs/curated/top_products/
outputs/curated/top_customers/

Running revenue and latest customer order results
are included in the corresponding analytics outputs.

## 10. Conclusion

Window functions provide advanced analytical
capabilities for QuickCart.

They support ranking, cumulative calculations
and latest-record identification while preserving
the required analytical grouping.

These operations help the business understand
product performance, customer value and revenue trends.
