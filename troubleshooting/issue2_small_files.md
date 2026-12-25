# ISSUE 2 – SMALL FILE PROBLEM IN PYSPARK

## 1. Issue Overview

**Issue Name:** Small Files Problem  
**Project:** QuickCart – Large-Scale Data Processing Using PySpark  
**Category:** Storage and Performance Optimization  
**Technology:** Apache Spark / PySpark / Parquet

The small files problem occurs when a dataset is stored as a large number of very small files instead of a manageable number of appropriately sized files.

Although Parquet is an efficient columnar storage format, creating too many small Parquet files can reduce performance during reading and writing.

## 2. Scenario

QuickCart processes orders, customers, products, payments and deliveries.

The pipeline writes curated datasets to Parquet format for downstream analytics.

If the pipeline creates many small output partitions, the storage directory may contain a large number of small Parquet files.

When Spark reads these files, it must spend additional time discovering files, opening them and planning tasks.

This can increase processing overhead.

## 3. Symptoms

Possible symptoms include:

- A large number of small Parquet files.
- Slow file listing and dataset loading.
- Increased overhead during Spark job planning.
- Too many small tasks during processing.
- Inefficient storage organization.
- Slower downstream analytics.

## 4. Possible Root Causes

1. Writing data with too many partitions.
2. Processing small batches separately.
3. Repeatedly appending small amounts of data.
4. Partitioning by a column with too many distinct values.
5. Writing each small group of records separately.
6. Using excessive repartitioning before storage.

## 5. Investigation

### Step 1: Inspect output files

Use Python to inspect the Parquet directory.

```python
from pathlib import Path

parquet_path = Path("outputs/parquet/sales_by_month")

files = list(parquet_path.rglob("*.parquet"))

print("Total Parquet files:", len(files))

for file in files[:20]:
    print(file, "Size:", file.stat().st_size, "bytes")
```

This displays the number and sizes of Parquet files in the selected output directory.

### Step 2: Inspect Spark partitions

```python
print(
    "Number of partitions:",
    sales_df.rdd.getNumPartitions()
)
```

This helps understand the current DataFrame partition count before writing.

### Step 3: Review the output directory

Check whether the output contains excessive small files and whether the partition structure is appropriate for the data.

## 6. Resolution Strategy

### Solution 1: Use Coalesce Before Writing

`coalesce()` can reduce the number of partitions without a full shuffle in common cases.

```python
optimized_df = sales_df.coalesce(4)
```

This can reduce the number of output files, but it may create uneven partition sizes.

### Solution 2: Use Repartition When Redistribution Is Needed

```python
optimized_df = sales_df.repartition(4)
```

Repartitioning redistributes data across the requested number of partitions and generally involves a shuffle.

Choose between `coalesce()` and `repartition()` based on the data distribution and performance requirements.

### Solution 3: Write Partitioned Parquet Data

For QuickCart, monthly sales can be stored using an order-month partition.

```python
from pyspark.sql import functions as F

sales_df = sales_df.withColumn(
    "order_month",
    F.date_format("order_date", "yyyy-MM")
)

(
    sales_df
    .write
    .mode("overwrite")
    .partitionBy("order_month")
    .parquet("outputs/parquet/sales_by_month")
)
```

This creates a directory structure organized by month.

Partitioning should use columns that support common filtering and do not create excessive numbers of tiny partitions.

### Solution 4: Control Output Partition Count

```python
(
    optimized_df
    .write
    .mode("overwrite")
    .parquet("outputs/parquet/optimized_sales")
)
```

Select an appropriate number of partitions before writing rather than blindly increasing or decreasing the count.

## 7. Prevention

- Avoid unnecessary repartitioning.
- Avoid writing each small batch as a separate collection of tiny files.
- Choose partition columns carefully.
- Use coalesce when reducing partitions is appropriate.
- Use repartition when data redistribution is required.
- Monitor Parquet file sizes.
- Review the number of generated files after each pipeline run.
- Avoid high-cardinality partition columns unless there is a clear requirement.

## 8. Validation

After optimization:

1. Count the generated Parquet files.
2. Inspect their file sizes.
3. Read the Parquet dataset again using Spark.
4. Verify the output schema.
5. Compare the output row count with the source DataFrame.
6. Compare important business metrics before and after writing.
7. Check whether file reading performance has improved.

Example read-back validation:

```python
read_back_df = spark.read.parquet(
    "outputs/parquet/optimized_sales"
)

print("Original rows:", optimized_df.count())
print("Read-back rows:", read_back_df.count())

read_back_df.printSchema()
```

The original and read-back record counts should match when the write is expected to preserve all records.

## 9. Expected Outcome

The objective is to create a more manageable Parquet file layout and reduce unnecessary file-management overhead.

The correct number and size of files depend on the dataset size, available resources and downstream access patterns.

Actual performance improvement must be measured after execution.

## 10. Conclusion

The small files problem can affect the performance of large-scale data processing systems.

By selecting appropriate partition counts, using coalesce or repartition correctly and organizing Parquet outputs carefully, QuickCart can maintain a more efficient storage layout.

**Issue Status:** Documented. File-count and performance improvements must be verified using actual output files.
