# PERFORMANCE OPTIMIZATION REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Spark Performance Optimization
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

As QuickCart's transaction volume increases,
processing data with inefficient transformations
can result in slow execution and unnecessary
resource consumption.

Apache Spark uses distributed execution to process
large datasets across available resources.

However, poorly designed transformations, unnecessary
shuffles, data skew and unsuitable joins can reduce
performance.

This module examines Spark execution plans and
applies appropriate optimization techniques.

## 2. Objective

The objectives are:

1. Understand Spark execution plans.
2. Identify unnecessary data operations.
3. Apply early filtering.
4. Reduce unnecessary column selection.
5. Evaluate join strategies.
6. Investigate data skew.
7. Understand caching and persistence.
8. Compare execution behaviour before and after
   optimization.

## 3. Spark Execution Plan Analysis

Spark DataFrames use lazy evaluation.

Transformations such as select(), filter() and join()
build a logical execution plan.

Actual execution begins when an action such as
count(), show() or write() is executed.

The explain() method displays the execution plan.

Example:

df.explain("formatted")

The execution plan helps identify:

- File scans.
- Filters.
- Column projections.
- Join operations.
- Exchange operations.
- Shuffle stages.
- Physical execution strategies.

## 4. Optimization 1 – Early Filtering

Problem:

Processing unnecessary records increases the amount
of data carried through later transformations.

Solution:

Apply suitable filters as early as possible.

Example:

orders_df.filter(
    col("quantity") > 0
)

Business benefit:

Reduces the number of invalid records entering
downstream transformations.

## 5. Optimization 2 – Column Pruning

Problem:

Reading and carrying unnecessary columns increases
data processing and memory requirements.

Solution:

Select only the required columns.

Example:

orders_df.select(
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount"
)

Business benefit:

Reduces unnecessary data movement and supports
more efficient transformations.

## 6. Optimization 3 – Broadcast Join

Problem:

Joining a large transaction dataset with a small
dimension dataset can require expensive data movement.

Solution:

Evaluate broadcast joins when the smaller dataset
fits safely within available executor memory.

Example:

from pyspark.sql.functions import broadcast

orders_df.join(
    broadcast(products_df),
    "product_id",
    "left"
)

Business benefit:

Broadcasting can avoid a large shuffle for suitable
join workloads.

The strategy must be confirmed using the execution
plan and actual dataset size.

## 7. Optimization 4 – Data Skew

Data skew occurs when some partition keys contain
significantly more records than other keys.

QuickCart's supplied data includes concentrated
city and product values.

Examples include:

- Hyderabad.
- Product P0001.

A skewed join or aggregation can cause some tasks
to process much more data than others.

Investigation includes examining key frequencies,
partition sizes and task execution behaviour.

Possible solutions include:

- Appropriate repartitioning.
- Salting highly skewed keys.
- Pre-aggregation.
- Broadcast joins when suitable.

## 8. Optimization 5 – Cache and Persist

Caching stores an intermediate DataFrame so that
repeated operations can reuse previously computed
results.

It is useful when the same DataFrame is reused
multiple times.

Caching every intermediate DataFrame is not
recommended because it can increase memory pressure.

The decision must consider reuse frequency,
dataset size and available memory.

## 9. Optimization 6 – Partition Management

Partitioning affects parallel execution and
output-file generation.

Too few partitions can reduce parallelism.

Too many partitions can create excessive scheduling
overhead and small output files.

Partition counts must be selected based on data volume,
workload and execution resources.

## 10. Before-and-After Evaluation

Performance evaluation uses equivalent input data
and identical business logic.

The following information is recorded:

| Measurement | Baseline | Optimized |
|---|---|---|
| Execution time | Measured baseline | Measured optimized run |
| Input record count | Recorded | Recorded |
| Output record count | Recorded | Recorded |
| Execution plan | Captured | Captured |
| Shuffle behaviour | Examined | Examined |
| Result correctness | Validated | Validated |

Performance improvements are accepted only when
the optimized implementation preserves the expected
business result.

## 11. Conclusion

Performance optimization is essential for building
scalable PySpark applications.

The QuickCart pipeline applies early filtering,
column pruning, appropriate join strategies,
partition management and execution-plan analysis.

Optimization decisions are based on workload
characteristics rather than applying every technique
without measurement.
