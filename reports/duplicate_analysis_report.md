# DUPLICATE ANALYSIS REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Data Quality and Cleansing
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

Duplicate records are a major data-quality problem in
large-scale e-commerce systems.

QuickCart receives transaction information from multiple
business channels. During data ingestion, the same record
may appear more than once because of repeated uploads,
source-system retries or inconsistent transaction updates.

If duplicate records are processed without investigation,
they can cause incorrect sales calculations, inaccurate
customer statistics and unreliable business reports.

This module identifies duplicate records using business
keys and distinguishes exact duplicates from conflicting
records.

## 2. Objective

The objective of duplicate analysis is to:

1. Identify repeated business keys.
2. Detect exact duplicate records.
3. Identify conflicting records sharing the same key.
4. Prevent duplicate transactions from inflating revenue.
5. Preserve duplicate records for investigation.
6. Maintain an auditable record of duplicate handling.

## 3. Business Key Identification

A business key uniquely identifies a logical record
within a dataset.

The following keys are used for QuickCart:

| Dataset | Business Key |
|---|---|
| Orders | order_id + product_id |
| Customers | customer_id |
| Products | product_id |
| Payments | payment_id |
| Deliveries | delivery_id |

For the orders dataset, order_id alone is not sufficient
because one order can contain multiple products.

The combination of order_id and product_id identifies
an order line.

## 4. Types of Duplicates

### 4.1 Exact Duplicates

Exact duplicates contain identical values across all
relevant columns.

Example:

| order_id | product_id | quantity | unit_price |
|---|---|---:|---:|
| ORD1001 | P001 | 2 | 500 |
| ORD1001 | P001 | 2 | 500 |

These records represent repeated copies of the same
order-line information.

### 4.2 Conflicting Duplicates

Conflicting duplicates share the same business key
but contain different values.

Example:

| order_id | product_id | quantity | unit_price |
|---|---|---:|---:|
| ORD1002 | P002 | 2 | 500 |
| ORD1002 | P002 | 3 | 500 |

These records cannot be safely removed without
investigating which record represents the correct
business transaction.

### 4.3 Master Data Duplicates

Duplicate customer_id or product_id values can create
incorrect joins and increase the number of output rows.

Master data must be checked before integration.

### 4.4 Payment and Delivery Duplicates

Payment and delivery records require separate analysis.

Multiple payment attempts, split payments and delivery
events may be legitimate business events.

Therefore, repeated order_id values in payment or delivery
datasets are not automatically duplicates.

## 5. Duplicate Detection Methodology

PySpark DataFrames are used to group records by their
respective business keys.

The count of each key is calculated using groupBy()
and count().

Keys with a count greater than one are identified
as repeated keys.

Exact duplicate rows are examined separately from
conflicting records.

The duplicate analysis preserves the original source
records for traceability.

## 6. Duplicate Handling Strategy

The following rules are applied:

- Exact duplicate order-line records are identified
  separately from conflicting records.
- Conflicting order-line records are quarantined
  for investigation.
- Duplicate customer and product master keys are
  checked before joining.
- Payment records are evaluated using payment_id.
- Delivery records are evaluated using delivery_id.
- Legitimate multiple payments or delivery events
  are preserved.
- No record is deleted solely because order_id repeats.

A deterministic resolution rule is required before
selecting a surviving record from conflicting records.

## 7. Output Structure

Duplicate records are stored under:

outputs/rejected/duplicate_records/

The analysis documentation is stored under:

reports/duplicate_analysis_report.md

The duplicate output retains the original business keys
and source columns so that the records can be investigated.

## 8. Business Impact

Duplicate detection protects QuickCart from:

- Inflated revenue.
- Incorrect order counts.
- Incorrect customer purchase frequency.
- Duplicate product master records.
- Unexpected join multiplication.
- Inconsistent payment reconciliation.

## 9. Conclusion

Duplicate analysis is an essential part of the QuickCart
data-quality process.

By distinguishing exact duplicates, conflicting records
and legitimate repeated business events, the pipeline
protects transaction accuracy and preserves important
source information for investigation.
