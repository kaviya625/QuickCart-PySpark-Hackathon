# INCREMENTAL DATA PROCESSING REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Extension: A2 – Incremental Processing
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

QuickCart receives new transaction data regularly.

Processing the entire historical dataset whenever
new records arrive can waste computing resources
and increase execution time.

Incremental processing addresses this problem
by processing newly arrived or changed records
while maintaining previously processed data.

The project uses Batch 1 and Batch 2 to demonstrate
incremental processing.

## 2. Objective

The objectives are:

1. Process Batch 1 as the initial dataset.
2. Process Batch 2 as incremental input.
3. Identify new and previously processed records.
4. Detect overlapping business keys.
5. Handle changed customer records.
6. Support schema evolution.
7. Prevent duplicate processing.
8. Maintain a processing checkpoint.

## 3. Batch Structure

### Batch 1

Batch 1 contains data from January to September 2026.

It provides the initial historical dataset.

### Batch 2

Batch 2 contains October 2026 data.

It includes:

- New order records.
- Existing order-line records.
- New and changed customer records.
- Payment records.
- Delivery records.
- An optional coupon_code column in orders.

The product master from Batch 1 is reused.

## 4. Watermark Strategy

A watermark identifies the point up to which
data has been successfully processed.

The selected watermark must be based on a
reliable date or ingestion timestamp.

For this project, order_date can be used for
time-based order selection.

However, a business-date watermark alone does
not detect every late-arriving or changed record.

Therefore, incremental processing also uses
business keys and batch-level processing metadata.

## 5. Incremental Processing Workflow

### Step 1 – Read Previous Checkpoint

Load the last successfully processed checkpoint.

### Step 2 – Read New Batch

Read the required Batch 2 datasets using
the defined schemas.

### Step 3 – Validate Input

Apply schema validation and data-quality rules.

### Step 4 – Identify Overlapping Records

Compare incoming order-line business keys
with previously processed keys.

The order-line key is:

order_id + product_id

### Step 5 – Separate New and Existing Records

Identify:

- New records.
- Previously processed records.
- Conflicting records.
- Invalid records.

### Step 6 – Process Changed Records

Customer master updates are evaluated using
customer_id and the available source information.

Changed records are handled using a defined
update strategy.

### Step 7 – Write Incremental Outputs

Write new or updated records using a controlled
output strategy.

### Step 8 – Update Checkpoint

Update the checkpoint only after the output
has been successfully written and validated.

## 6. Idempotency

Idempotency means that processing the same batch
again should not create duplicate business records
or change the result unexpectedly.

The QuickCart pipeline uses:

- Stable business keys.
- Duplicate detection.
- Controlled output writes.
- Batch identification.
- Checkpoint management.
- Post-write validation.

A rerun of an already processed batch must
produce the same logical output.

## 7. Schema Evolution

Batch 2 introduces an optional coupon_code
column in orders.csv.

Batch 1 does not contain this field.

The ingestion process supports this difference
by applying a compatible schema.

For Batch 1, coupon_code is represented as null.

For Batch 2, the supplied coupon_code value
is retained.

This allows both batches to be processed
using a consistent output schema.

## 8. Handling Overlapping Records

Batch 2 contains order-line records that overlap
with Batch 1.

These records are identified using the documented
business key:

order_id + product_id

Exact repeated records and conflicting records
are handled separately.

A conflicting record is not automatically treated
as a new transaction.

The resolution strategy must preserve the correct
business meaning of the record.

## 9. Validation

The incremental process checks:

1. Batch 1 processing.
2. Batch 2 processing.
3. New order-line identification.
4. Existing order-line identification.
5. Customer update handling.
6. Schema compatibility.
7. Duplicate prevention.
8. Same-batch rerun behaviour.
9. Final output consistency.

## 10. Business Benefits

Incremental processing provides:

- Reduced unnecessary reprocessing.
- Better support for regular data arrivals.
- Controlled handling of updated records.
- Improved pipeline efficiency.
- Repeatable batch execution.
- Reliable processing checkpoints.

## 11. Conclusion

Incremental processing makes the QuickCart
pipeline suitable for repeated data arrivals.

By combining watermark tracking, business-key
comparison, schema compatibility and idempotent
writes, the pipeline supports controlled processing
of new and changed records.
