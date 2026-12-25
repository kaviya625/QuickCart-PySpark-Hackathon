# TROUBLESHOOTING AND ISSUE RESOLUTION REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Troubleshooting and Performance Investigation
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

Large-scale data processing systems can experience
data-quality errors, inefficient execution,
memory pressure and incorrect analytical results.

The QuickCart project includes troubleshooting
scenarios to demonstrate how common data engineering
problems can be reproduced, investigated and resolved.

## 2. Troubleshooting Objectives

1. Identify the root cause of processing problems.
2. Reproduce issues using the supplied dataset.
3. Apply suitable corrections.
4. Validate corrected results.
5. Document technical observations.
6. Prevent the same problems from recurring.

## 3. T01 – Data Skew

### Problem

Data skew occurs when a small number of keys
contain a disproportionately large number of records.

The QuickCart dataset contains concentrated values
such as Hyderabad and product P0001.

### Root Cause

Uneven key distribution can cause some Spark
partitions to process substantially more records
than others.

This creates uneven task execution.

### Resolution

The key distribution is inspected before selecting
a mitigation strategy.

Suitable techniques include:

- Repartitioning.
- Salting hot keys.
- Pre-aggregation.
- Broadcast joins when appropriate.

### Validation

Compare key frequencies, partition distribution
and task execution behaviour.

## 4. T02 – Too Many Small Files

### Problem

Repeated output operations can generate a large
number of small Parquet files.

### Root Cause

Excessive output partitions or unsuitable write
strategies can create unnecessary files.

### Resolution

The number of output partitions is controlled
before writing.

Coalesce or repartition is selected according
to the required parallelism.

### Validation

Inspect the number and size of output files
before and after the correction.

## 5. T03 – Unexpected Row Multiplication

### Problem

A join produces more records than expected.

### Root Cause

One-to-many or many-to-many relationships
can multiply rows when multiple datasets
are joined using the same business key.

For example, an order with multiple payment
records can generate repeated order-line values.

### Resolution

The grain of every intermediate DataFrame
is defined.

Payment and delivery data are summarized
at the appropriate order-level grain before
being combined with order-line analytics.

### Validation

Compare:

- Source order-line count.
- Integrated order-line count.
- Distinct order-line keys.
- Net sales before and after integration.

## 6. T04 – Executor Memory Pressure

### Problem

Large transformations or unnecessary caching
can increase memory consumption.

### Root Cause

Possible causes include:

- Large intermediate DataFrames.
- Excessive caching.
- Large shuffles.
- Unnecessary columns.
- Oversized partitions.

### Resolution

The pipeline reduces unnecessary data,
selects only required columns and applies
appropriate partitioning.

Caching is restricted to DataFrames that
are reused and justify the memory cost.

### Validation

Review execution behaviour, task failures
and memory-related errors.

## 7. T05 – Slow Join

### Problem

Joining large datasets may require expensive
data movement and shuffle operations.

### Root Cause

An unsuitable join strategy or large shuffle
can increase execution time.

### Resolution

Inspect the Spark execution plan using explain().

Evaluate broadcast joins when one side of
the join is sufficiently small.

Filter and select required columns before
expensive joins.

### Validation

Compare execution plans, shuffle behaviour
and measured execution time.

## 8. T06 – Malformed Values

### Problem

Source datasets contain invalid numeric values
and malformed date strings.

### Root Cause

CSV source data may contain inconsistent
formats, unexpected characters or invalid values.

### Resolution

Explicit schemas and controlled parsing are used.

Valid alternate date formats are standardized.

Invalid values are separated into rejected
records with clear rejection reasons.

### Validation

Check accepted and rejected records and confirm
that invalid values do not enter sales calculations.

## 9. T07 – Incorrect Aggregation

### Problem

Sales totals may be higher than expected after
integrating payment or delivery records.

### Root Cause

The transaction grain may change after joins.

Repeated order-line records can be included
multiple times in the aggregation.

### Resolution

Sales calculations are performed at the
order-line grain.

Payment and delivery summaries are kept
separate from transaction-level revenue.

### Validation

Compare gross amount, discount amount
and net sales before and after integration.

## 10. T08 – Duplicate Output After Rerun

### Problem

Running the same batch repeatedly can create
duplicate output records.

### Root Cause

Appending the same processed records again
without an idempotent write strategy.

### Resolution

A controlled write strategy is used.

For complete rebuilds, the target output
is replaced safely.

For incremental processing, business keys
and batch checkpoints are used to avoid
reprocessing the same records.

### Validation

Process the same batch again and compare
the resulting record count and business keys.

## 11. Selected Troubleshooting Scenarios

The project prioritizes these three scenarios:

1. T03 – Unexpected Row Multiplication.
2. T06 – Malformed Values.
3. T08 – Duplicate Output After Rerun.

Additional scenarios T01, T02, T04, T05
and T07 provide further troubleshooting coverage.

## 12. Conclusion

Troubleshooting helps identify and correct
common data engineering problems.

The QuickCart project demonstrates how
data-quality controls, correct join design,
execution-plan analysis and idempotent processing
improve the reliability of a PySpark pipeline.
