# ISSUE 1 – DATA SKEW IN PYSPARK

## 1. Issue Overview

**Issue Name:** Data Skew  
**Project:** QuickCart – Large-Scale Data Processing Using PySpark  
**Category:** Performance Optimization  
**Technology:** Apache Spark / PySpark

Data skew occurs when data is distributed unevenly across Spark partitions.

In a distributed processing environment, Spark divides data into partitions and processes them across multiple tasks. If one partition contains significantly more records than the others, some tasks may take much longer to finish.

This can slow down the complete data processing pipeline.

## 2. Scenario

QuickCart processes a large volume of e-commerce order records.

During customer-wise or product-wise analysis, some customers or products may appear much more frequently than others.

When Spark performs a grouping or join operation using a highly repeated key, a large amount of data may be directed to a small number of partitions.

This can create an uneven workload.

## 3. Symptoms

Possible symptoms of data skew include:

- Some Spark tasks finish much later than others.
- A few partitions contain significantly more records.
- Grouping and join operations take longer.
- One or more tasks become processing bottlenecks.
- The overall Spark job takes longer than expected.

## 4. Possible Root Causes

1. A few customers generate a large percentage of orders.
2. Certain products appear much more frequently than other products.
3. Join keys have highly uneven frequency.
4. Data is partitioned using a column with a skewed distribution.
5. Large aggregations are performed on heavily repeated keys.

## 5. Investigation

### Step 1: Identify key frequency

Use PySpark to identify frequently occurring keys.

```python
from pyspark.sql import functions as F

customer_frequency = (
    orders_df
    .groupBy("customer_id")
    .count()
    .orderBy(F.desc("count"))
)

customer_frequency.show(20)
```

This helps identify customers with unusually high order counts.

### Step 2: Inspect partition distribution

```python
partition_counts = (
    orders_df
    .withColumn(
        "partition_id",
        F.spark_partition_id()
    )
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
)

partition_counts.show()
```

This displays the number of records in each current partition.

### Step 3: Review the execution plan

```python
orders_df.explain("formatted")
```

Review the execution plan to understand the operations Spark performs.

## 6. Resolution Strategy

### Solution 1: Repartition the DataFrame

Repartitioning can redistribute records across partitions.

```python
balanced_orders = orders_df.repartition(8)
```

The number of partitions should be selected based on the available resources and dataset size.

Note: Repartitioning by itself does not eliminate skew caused by a heavily repeated join key.

### Solution 2: Use Salting for Skewed Join Keys

Salting adds a temporary value to a skewed key to distribute its records across multiple partitions.

Example:

```python
from pyspark.sql import functions as F

salt_buckets = 4

salted_orders = orders_df.withColumn(
    "salt",
    F.floor(F.rand(seed=42) * salt_buckets)
)

salted_orders = salted_orders.withColumn(
    "salted_customer_id",
    F.concat(
        F.col("customer_id"),
        F.lit("_"),
        F.col("salt").cast("string")
    )
)
```

For a correct salted join, the corresponding customer-side data must be expanded to the same salt values and joined using the salted key.

After the join, the temporary salt column should be removed.

Salting should be applied only when skew is confirmed and the join logic supports it.

### Solution 3: Use Broadcast Join When Suitable

If one side of a join is genuinely small enough to fit safely in executor memory, a broadcast join may avoid shuffling that side.

```python
from pyspark.sql.functions import broadcast

result = orders_df.join(
    broadcast(customers_df),
    on="customer_id",
    how="left"
)
```

Broadcasting is not a general solution for all skewed joins. Check the size of the smaller DataFrame before using it.

## 7. Prevention

- Inspect key frequency before expensive joins.
- Monitor partition sizes.
- Avoid unnecessary repartitioning.
- Use broadcast joins only for suitable small datasets.
- Apply salting only to confirmed skewed keys.
- Review Spark execution plans.
- Monitor long-running tasks.

## 8. Validation

After applying an optimization:

1. Compare partition record counts.
2. Compare execution time before and after optimization.
3. Verify the output record count.
4. Check that no records are lost.
5. Compare important aggregation results.
6. Confirm that join results are correct.

## 9. Expected Outcome

The objective of resolving data skew is to distribute processing work more evenly and reduce task bottlenecks.

Actual performance improvement must be confirmed using execution measurements from the QuickCart environment.

## 10. Conclusion

Data skew is an important performance challenge in large-scale data processing.

By inspecting key distributions, monitoring partitions, reviewing execution plans and applying suitable techniques such as salting, PySpark workloads can be optimized while preserving data correctness.

**Issue Status:** Documented. Resolution and performance improvement must be verified through actual execution.
