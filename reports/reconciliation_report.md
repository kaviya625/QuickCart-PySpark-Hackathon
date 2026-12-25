# DATA RECONCILIATION REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Data Reconciliation
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

Data reconciliation is the process of comparing
records and business values across different stages
of a data pipeline.

QuickCart receives data from multiple sources.
During ingestion, cleansing, integration and
transformation, some records may be rejected,
quarantined or aggregated.

Reconciliation ensures that these differences
are understood and accounted for.

## 2. Objective

The objectives are:

1. Reconcile source and processed record counts.
2. Verify accepted and rejected records.
3. Validate customer and product references.
4. Reconcile payment and delivery records.
5. Identify unexpected row multiplication.
6. Validate financial calculations.
7. Verify Parquet output consistency.

## 3. Source Count Reconciliation

The source baseline is:

### Batch 1

| Dataset | Source Records |
|---|---:|
| Orders | 121,000 |
| Customers | 8,050 |
| Products | 606 |
| Payments | 56,427 |
| Deliveries | 51,465 |

### Batch 2

| Dataset | Source Records |
|---|---:|
| Orders | 10,500 |
| Customers | 500 |
| Products | Reused from Batch 1 |
| Payments | 4,697 |
| Deliveries | 4,295 |

These values represent source-file record counts.
They are not cleaned-record counts or final output counts.

## 4. Record-Level Reconciliation

For every source dataset, the pipeline records:

- Total source records.
- Accepted records.
- Rejected records.
- Exact duplicate records.
- Conflicting duplicate records.
- Records with invalid values.
- Records with missing business keys.

The accepted and rejected categories must be
defined consistently to prevent double counting.

A record with multiple quality issues is counted
once in the overall rejected-record total.

## 5. Customer Reconciliation

Customer references in accepted order-line records
are compared with the customer master.

The analysis identifies:

- Matched customer records.
- Missing customer IDs.
- Unknown customer IDs.
- Duplicate customer master keys.

Unmatched order records remain identifiable
for investigation.

## 6. Product Reconciliation

Product references in accepted order-line records
are compared with the product master.

The analysis identifies:

- Matched product records.
- Missing product IDs.
- Unknown product IDs.
- Duplicate product master keys.

Unmatched product references are not silently removed.

## 7. Payment Reconciliation

Payment records are compared with the order dataset.

The analysis identifies:

- Orders with matching payments.
- Orders without payment records.
- Payments without matching orders.
- Multiple payment transactions for an order.
- Payment records with invalid amounts or statuses.

Payment transaction totals are reconciled separately
from order-line net sales.

## 8. Delivery Reconciliation

Delivery records are compared with order information.

The analysis identifies:

- Orders with delivery records.
- Orders without delivery records.
- Deliveries without matching orders.
- Multiple delivery records.
- Invalid delivery dates.

Delivery duration calculations are validated
using the dispatch and delivery dates.

## 9. Financial Reconciliation

The sales calculation follows:

gross_amount = quantity * unit_price

discount_amount = discount

net_sales = gross_amount - discount_amount

The following values are reconciled:

- Total gross amount.
- Total discount.
- Total net sales.

Financial comparisons use the same accepted
order-line records and aggregation grain.

Customer, product, payment and delivery joins
must not unexpectedly increase sales totals.

## 10. Join Reconciliation

Before and after each join, the pipeline checks:

- Record count.
- Distinct order-line business keys.
- Duplicate dimension keys.
- Unmatched references.
- Unexpected row multiplication.

A difference in counts must be explained
using the relationship between the datasets.

## 11. Parquet Reconciliation

After writing curated data to Parquet,
the stored dataset is read back.

The following values are compared:

- Schema.
- Record count.
- Distinct business keys.
- Total net sales.
- Partition structure.

## 12. Conclusion

Reconciliation protects the accuracy and reliability
of QuickCart's data pipeline.

It ensures that records are accounted for,
financial values remain consistent and integration
differences are properly explained.

Reconciliation is an important control before
publishing analytics-ready data.
