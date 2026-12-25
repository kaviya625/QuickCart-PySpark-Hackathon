# PARQUET STORAGE AND PARTITION MANAGEMENT REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Partitioned Storage
Technology: Python, PySpark, Parquet

---

## 1. Introduction

QuickCart requires a reliable storage format for
processed and analytics-ready datasets.

CSV is convenient for raw data exchange, but it is
not the most efficient format for repeated analytical
queries involving large datasets.

Apache Parquet provides a columnar storage format
suitable for analytical workloads.

The QuickCart pipeline uses Parquet to store
curated datasets.

## 2. Objective

The objectives are:

1. Store cleaned and integrated data in Parquet.
2. Apply suitable partitioning.
3. Improve analytical read efficiency.
4. Preserve data types and schema information.
5. Read stored data back into Spark.
6. Validate saved records and financial totals.
7. Prevent duplicate output during reruns.

## 3. Why Parquet?

Parquet is a columnar file format.

Its main benefits include:

- Column-oriented storage.
- Compression support.
- Schema information.
- Efficient analytical reads.
- Support for partitioned datasets.
- Compatibility with Spark SQL.

When a query requires only selected columns,
Parquet can avoid reading unrelated columns.

## 4. Storage Architecture

Curated outputs are stored under:

outputs/parquet/

The monthly sales dataset uses the following
partition strategy:

outputs/parquet/sales_by_month/

The order month is used as a partition column
because monthly reporting is an important
QuickCart analytical requirement.

## 5. Partitioning Strategy

Partitioning divides data into separate storage
directories based on one or more column values.

For example:

sales_by_month/
    order_month=2026-01/
    order_month=2026-02/
    order_month=2026-03/

The exact directories depend on the months
present in the processed dataset.

Partition pruning allows Spark to avoid reading
unnecessary partitions when a query filters
by order_month.

High-cardinality columns such as customer_id
are not selected casually for partitioning because
they can create too many small files.

## 6. Parquet Write Process

The storage process follows these steps:

1. Select the final curated DataFrame.
2. Validate its schema.
3. Select an appropriate partition column.
4. Write the DataFrame in Parquet format.
5. Use a controlled output mode.
6. Verify the generated directory structure.

Example:

sales_df.write \
    .mode("overwrite") \
    .partitionBy("order_month") \
    .parquet("outputs/parquet/sales_by_month/")

The overwrite mode is appropriate when the complete
target dataset is rebuilt from the authoritative
input data.

For incremental processing, partition-specific
replacement or a suitable transactional storage
strategy is required.

## 7. Parquet Read Process

Saved Parquet data is read using Spark.

Example:

parquet_df = spark.read.parquet(
    "outputs/parquet/sales_by_month/"
)

The schema and records are inspected after reading.

## 8. Storage Validation

The following validations protect data consistency:

### Schema Validation

Compare the schema of the original DataFrame
with the schema of the Parquet DataFrame.

### Row Count Validation

Compare the record counts before and after writing.

### Financial Validation

Compare total net sales before and after storage.

### Partition Validation

Verify that expected order_month partitions
are present.

### Sample Record Validation

Inspect sample rows from the saved dataset.

## 9. File Management

Parquet output directories are managed separately
from raw CSV input data.

Raw datasets remain unchanged.

Temporary Spark files and unnecessary generated
artifacts are excluded from source control.

## 10. Conclusion

Parquet provides an efficient and structured
storage layer for QuickCart's processed datasets.

Partitioning by order month supports time-based
analytics, while read-back validation protects
the consistency of stored data.
