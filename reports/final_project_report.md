# FINAL PROJECT REPORT

# QUICKCART – LARGE-SCALE DATA PROCESSING USING PYSPARK

---

## PROJECT INFORMATION

Project Name: QuickCart – Large-Scale Data Processing Using PySpark

Hackathon: Real-Time Model Hackathon – Day 05

Domain: E-Commerce Data Engineering

Technology: Python, PySpark, Spark SQL, CSV, Parquet, Git, GitHub

---

## 1. EXECUTIVE SUMMARY

QuickCart is a multi-channel e-commerce company
that receives large amounts of data from its website
and mobile application.

The company maintains separate datasets for orders,
customers, products, payments and deliveries.

As data volume increases, the existing Pandas-based
processing approach becomes slower and may encounter
memory limitations and inconsistent results.

This project develops a scalable data-processing
workflow using Apache PySpark.

The solution covers distributed data ingestion,
schema validation, data-quality processing,
multi-source integration, business analytics,
Window functions, Parquet storage, performance
investigation and incremental processing.

The objective is to provide reliable analytics-ready
data while maintaining data quality and transaction
accuracy.

## 2. PROBLEM STATEMENT

QuickCart's existing data-processing approach
faces several challenges:

- Increasing transaction volume.
- Slow processing of large datasets.
- Memory limitations.
- Missing and invalid values.
- Duplicate business records.
- Inconsistent source formats.
- Unmatched customer and product references.
- Incorrect results caused by join multiplication.
- Inefficient analytical processing.
- Repeated processing of previously loaded data.

A reliable and scalable data-engineering workflow
is required to address these challenges.

## 3. PROJECT OBJECTIVES

The project aims to:

1. Ingest multiple CSV datasets using PySpark.
2. Define and validate explicit schemas.
3. Profile source datasets.
4. Identify and handle data-quality issues.
5. Detect duplicate business keys.
6. Integrate multiple business datasets.
7. Calculate sales and customer metrics.
8. Apply Window functions.
9. Store curated data in Parquet format.
10. Investigate and optimize Spark execution.
11. Reconcile source and output records.
12. Support repeatable incremental processing.

## 4. DATASET OVERVIEW

The project uses five QuickCart datasets.

### Orders

Contains order-line transaction details.

Important fields include:

- order_id
- order_date
- customer_id
- product_id
- quantity
- unit_price
- discount
- channel
- city

### Customers

Contains customer master information.

Important fields include:

- customer_id
- customer_name
- email
- city
- customer_segment
- registration_date

### Products

Contains product master information.

Important fields include:

- product_id
- product_name
- category
- brand
- list_price
- active_flag

### Payments

Contains payment transaction information.

Important fields include:

- payment_id
- order_id
- payment_date
- payment_method
- payment_amount
- payment_status

### Deliveries

Contains delivery information.

Important fields include:

- delivery_id
- order_id
- dispatch_date
- delivery_date
- delivery_status
- courier_partner

## 5. BATCH STRUCTURE

The supplied dataset contains two batches.

### Batch 1

Contains January–September 2026 data.

| Dataset | Records |
|---|---:|
| Orders | 121,000 |
| Customers | 8,050 |
| Products | 606 |
| Payments | 56,427 |
| Deliveries | 51,465 |

### Batch 2

Contains October 2026 data.

| Dataset | Records |
|---|---:|
| Orders | 10,500 |
| Customers | 500 |
| Products | Reused from Batch 1 |
| Payments | 4,697 |
| Deliveries | 4,295 |

Batch 2 supports incremental processing and
includes overlapping transaction records,
customer changes and an optional coupon_code field.

## 6. TECHNOLOGY STACK

### Python

Used for application logic, data processing
and reusable functions.

### PySpark

Used for distributed data processing through
DataFrames and Spark SQL.

### Spark SQL

Used for structured transformations,
aggregations and analytical queries.

### CSV

Used as the source data format.

### Parquet

Used for storing curated analytical datasets.

### Git and GitHub

Used for version control, collaboration
and project documentation.

## 7. SYSTEM ARCHITECTURE

The project follows a structured data-processing
architecture.

### Stage 1 – Raw Data Ingestion

Read orders, customers, products, payments
and deliveries.

### Stage 2 – Schema Validation

Validate required columns, data types and
schema compatibility.

### Stage 3 – Source Profiling

Inspect source counts, nulls, distinct keys,
duplicates and data characteristics.

### Stage 4 – Data Quality

Identify missing values, invalid numbers,
malformed dates and duplicate business keys.

### Stage 5 – Data Cleansing

Standardize valid records and separate
rejected records.

### Stage 6 – Data Integration

Join orders with customer and product
information and integrate payment and delivery
data using appropriate aggregation levels.

### Stage 7 – Business Analytics

Calculate sales, customer, product, payment
and delivery metrics.

### Stage 8 – Window Functions

Implement ranking, cumulative revenue
and latest-order calculations.

### Stage 9 – Storage

Write curated datasets in Parquet format
with suitable partitioning.

### Stage 10 – Performance Investigation

Inspect execution plans and evaluate
optimization techniques.

### Stage 11 – Reconciliation

Compare record counts and financial totals
across processing stages.

### Stage 12 – Incremental Processing

Process new and changed records while
preventing duplicate output.

## 8. DATA QUALITY RULES

The following business rules govern
order-line validation.

| Field | Validation Rule |
|---|---|
| order_id | Required |
| product_id | Required |
| customer_id | Must be present for a valid customer reference |
| quantity | Positive integer |
| unit_price | Greater than zero |
| discount | Non-negative |
| discount | Not greater than gross amount |
| order_date | Valid supported date format |

The order-line business key is:

order_id + product_id

Malformed dates and invalid numeric values
are separated from accepted records.

Missing and unmatched customer and product
references remain identifiable.

## 9. DATA TRANSFORMATION

Financial values are calculated using:

gross_amount = quantity * unit_price

discount_amount = discount

net_sales = gross_amount - discount_amount

The calculation is performed using validated
order-line records.

Data standardization includes:

- Trimming unnecessary spaces.
- Standardizing category names.
- Standardizing channel values.
- Standardizing city values.
- Parsing supported date formats.
- Converting numeric fields into appropriate types.

## 10. MULTI-SOURCE INTEGRATION

The project combines the five datasets using
their business relationships.

| Integration | Join Key |
|---|---|
| Orders and Customers | customer_id |
| Orders and Products | product_id |
| Orders and Payments | order_id |
| Orders and Deliveries | order_id |

The integration process accounts for
one-to-many relationships.

Payment and delivery records are summarized
at the appropriate order-level grain when
combined with order-line analytics.

Unmatched records are retained for investigation.

## 11. BUSINESS ANALYTICS

The project provides the following analytical outputs:

### Sales Analytics

- Daily net sales.
- Monthly net sales.
- Gross amount.
- Discount amount.
- Net sales.

### Product Analytics

- Category-wise revenue.
- Quantity sold.
- Top 10 products per category.

### Channel Analytics

- Website performance.
- Mobile application performance.
- Revenue by sales channel.

### Customer Analytics

- Customer lifetime spend.
- Distinct order count.
- Repeat customer identification.
- Top 10 customers per city.
- Latest customer order.

### Payment Analytics

- Payment method summary.
- Payment status summary.
- Missing payment identification.
- Unmatched payment identification.

### Delivery Analytics

- Delivery status summary.
- Courier partner analysis.
- Delivery duration.
- Missing delivery identification.

## 12. WINDOW FUNCTION IMPLEMENTATION

PySpark Window functions are used for
advanced analytical calculations.

### Product Ranking

Ranks products within each category
based on net sales.

### Customer Ranking

Ranks customers within each city
based on total spend.

### Running Revenue

Calculates cumulative daily net sales
ordered by transaction date.

### Latest Customer Order

Identifies the latest order for each
customer using customer partitioning
and descending date ordering.

## 13. PARQUET STORAGE

Curated datasets are stored using Parquet.

The sales dataset is partitioned by order month.

The storage process includes:

- Parquet writing.
- Partition management.
- Parquet reading.
- Schema validation.
- Row-count comparison.
- Financial-total comparison.

This supports structured storage and
efficient analytical access.

## 14. PERFORMANCE OPTIMIZATION

The project examines several Spark
performance techniques.

### Early Filtering

Removes unnecessary records before
expensive transformations where appropriate.

### Column Pruning

Selects only required columns.

### Broadcast Joins

Evaluates broadcasting smaller dimension
datasets when suitable.

### Data Skew Investigation

Examines highly concentrated keys and
uneven partition distribution.

### Caching and Persistence

Uses caching when repeated operations
justify the memory cost.

### Execution Plan Analysis

Uses explain() to inspect logical and
physical execution plans.

## 15. TROUBLESHOOTING

The project addresses common data-engineering
problems.

The selected scenarios include:

### T03 – Unexpected Row Multiplication

Investigates incorrect join cardinality
and duplicate business keys.

### T06 – Malformed Values

Investigates invalid numeric values and
malformed date strings.

### T08 – Duplicate Output After Rerun

Investigates repeated processing and
implements controlled output handling.

Additional scenarios include data skew,
small files, memory pressure, slow joins
and incorrect aggregation.

## 16. INCREMENTAL PROCESSING

Batch 1 is used as the initial dataset.

Batch 2 is used as incremental input.

The pipeline identifies new, existing
and conflicting records using business keys.

The incremental process includes:

- Watermark management.
- Batch identification.
- Business-key comparison.
- Schema compatibility.
- Duplicate prevention.
- Controlled output writes.
- Checkpoint management.

The optional coupon_code field introduced
in Batch 2 is handled through schema evolution.

## 17. DATA RECONCILIATION

Reconciliation compares:

- Source records.
- Accepted records.
- Rejected records.
- Duplicate records.
- Unmatched records.
- Integrated records.
- Curated outputs.
- Parquet records.

Financial reconciliation compares gross amount,
discount amount and net sales.

Payment and delivery integration must not
incorrectly increase order-line revenue.

## 18. TESTING

Testing covers:

1. Source ingestion.
2. Schema validation.
3. Null validation.
4. Numeric validation.
5. Date validation.
6. Duplicate detection.
7. Sales calculations.
8. Multi-source joins.
9. Window functions.
10. Parquet storage.
11. Reconciliation.
12. Incremental loading.

Unit tests and integration tests verify
the correctness of individual modules
and the complete pipeline.

## 19. TEAM RESPONSIBILITIES

The project is divided across four members.

Member 1:
Data generation, ingestion and schema validation.

Member 2:
Data quality, duplicate detection and cleansing.

Member 3:
Multi-source integration, business analytics
and Window functions.

Member 4:
Parquet storage, performance optimization,
reconciliation and pipeline execution.

All members contribute to testing,
GitHub collaboration and final demonstration.

## 20. EXPECTED BUSINESS BENEFITS

The QuickCart solution provides:

- Structured data ingestion.
- Improved data-quality control.
- Reliable transaction integration.
- Accurate sales calculations.
- Customer and product insights.
- Payment and delivery visibility.
- Efficient analytical storage.
- Better processing repeatability.
- Improved troubleshooting capability.

## 21. CONCLUSION

The QuickCart project demonstrates an end-to-end
data engineering workflow using Apache PySpark.

It addresses the major stages of a modern
data-processing pipeline, including ingestion,
data-quality validation, transformation,
integration, analytics, storage, performance
optimization and reconciliation.

By using distributed processing, structured
validation rules and controlled data integration,
the solution provides a foundation for reliable
e-commerce analytics.

The project demonstrates how PySpark DataFrames,
Spark SQL, Window functions and Parquet storage
can be combined to process large-scale business
datasets in a structured and maintainable manner.

## 22. REFERENCES

1. Real-Time Model Hackathon – Day 05
   Trainer-Provided Instructions.

2. QuickCart Synthetic Dataset and Dataset README.

3. Apache Spark Documentation:
   https://spark.apache.org/docs/latest/

4. PySpark API Documentation:
   https://spark.apache.org/docs/latest/api/python/

5. Apache Parquet Documentation:
   https://parquet.apache.org/docs/
