# SOURCE DATA PROFILING REPORT

## Project Information
Project: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Mission: Mission 1 – Distributed Data Ingestion
Technology: Python, PySpark, CSV

## 1. Objective

The objective of source data profiling is to understand the structure,
volume, quality and characteristics of all incoming QuickCart datasets
before performing data transformations.

QuickCart receives data from five different sources:
orders, customers, products, payments and deliveries.

Profiling helps identify missing values, duplicate records, invalid
values, inconsistent formats and potential integration problems.

## 2. Source Dataset Overview

The supplied dataset contains two batches.

Batch 1 represents January–September 2026.
Batch 2 represents October 2026 and supports incremental processing.

### Batch 1

| Dataset | Records |
|---|---:|
| orders.csv | 121,000 |
| customers.csv | 8,050 |
| products.csv | 606 |
| payments.csv | 56,427 |
| deliveries.csv | 51,465 |

### Batch 2

| Dataset | Records |
|---|---:|
| orders.csv | 10,500 |
| customers.csv | 500 |
| products.csv | Reuse Batch 1 |
| payments.csv | 4,697 |
| deliveries.csv | 4,295 |

These are source-file row counts, not cleaned or accepted record counts.

## 3. Dataset Description

### Orders
Contains order-line transaction information.

Important columns:
order_id, order_date, customer_id, product_id, quantity,
unit_price, discount, channel and city.

### Customers
Contains customer master information.

Important columns:
customer_id, customer_name, email, city, customer_segment
and registration_date.

### Products
Contains product master information.

Important columns:
product_id, product_name, category, brand, list_price
and active_flag.

### Payments
Contains payment transaction information.

Important columns:
payment_id, order_id, payment_date, payment_method,
payment_amount and payment_status.

### Deliveries
Contains delivery information.

Important columns:
delivery_id, order_id, dispatch_date, delivery_date,
delivery_status and courier_partner.

## 4. Profiling Requirements

The pipeline must inspect:

1. Total number of records.
2. Total number of columns.
3. Column names and data types.
4. Null and blank values.
5. Distinct business keys.
6. Duplicate business keys.
7. Invalid numeric values.
8. Date formats and malformed dates.
9. Unexpected categories.
10. Unmatched customer and product references.

## 5. Important Dataset Observations

The supplied dataset intentionally contains:

- Missing and unknown customer IDs.
- Missing and unknown product IDs.
- Invalid quantities and unit prices.
- Negative and excessive discounts.
- Malformed and alternate-format dates.
- Inconsistent channel and city text.
- Duplicate order-line records.
- Conflicting order-line records.
- Duplicate master-data keys.
- Repeated payment references.
- Orphan payment and delivery records.
- Skewed city and product values.

## 6. Profiling Methodology

PySpark will be used to read each CSV dataset and inspect its
schema, record count, null values and distinct keys.

The raw source data will be preserved during profiling.

No records will be silently removed during this stage.

## 7. Expected Outcome

The profiling stage will establish the source-data baseline
required for schema validation and data-quality processing.

## 8. Conclusion

Source profiling provides the foundation for reliable data
engineering. It helps the QuickCart team understand the incoming
data before applying cleaning, integration and analytics operations.

Actual Spark profiling results will be recorded after execution.
