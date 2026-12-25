# QUICKCART – FINAL PROJECT REPORT

## End-to-End Data Engineering, SQL Validation & Power BI Analytics

---

## 1. Abstract

QuickCart is an e-commerce data engineering project designed to process and analyze large volumes of data generated through website and mobile application transactions.

The company maintains multiple datasets, including orders, customers, products, payments and deliveries. As data volume increases, traditional data processing approaches can face performance, memory and data quality challenges.

To address these challenges, this project develops a scalable data processing workflow using Apache Spark with PySpark. SQL is used for validation and business queries, while Power BI is used to visualize the curated analytical results.

The workflow includes data ingestion, schema definition, data cleaning, duplicate detection, invalid record handling, data integration, business analytics, window functions, Parquet storage, reconciliation and visualization.

## 2. Introduction

E-commerce platforms generate large amounts of structured data through customer orders, product purchases, payments and delivery activities.

Processing these datasets requires a reliable workflow that can handle data quality issues while preserving accurate business information.

The QuickCart project focuses on building an end-to-end data engineering pipeline that transforms raw CSV datasets into clean, integrated and analytics-ready outputs.

## 3. Problem Statement

QuickCart receives data from multiple sources. The datasets may contain:

- Missing values
- Duplicate records
- Invalid quantities and prices
- Malformed dates
- Unmatched customer and product records
- Missing payment and delivery information
- Inconsistent data across different batches

Traditional processing can become difficult as the volume of data grows.

Therefore, a scalable and repeatable data processing workflow is required.

## 4. Project Objectives

The major objectives are:

1. Ingest multiple CSV datasets using PySpark.
2. Define explicit schemas and inspect source data.
3. Identify and handle null values and duplicate records.
4. Detect invalid values and malformed dates.
5. Separate clean and rejected records.
6. Integrate orders, customers, products, payments and deliveries.
7. Calculate gross amount, discounts and net sales.
8. Perform business analytics using PySpark.
9. Implement Window functions.
10. Store curated outputs in Parquet format.
11. Validate results using SQL.
12. Develop an interactive Power BI dashboard.
13. Demonstrate reconciliation and repeatable processing.

## 5. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Programming language |
| Apache Spark | Distributed data processing engine |
| PySpark | Python interface for Apache Spark |
| SQL | Data validation and business queries |
| Power BI | Dashboard and visualization |
| Parquet | Columnar storage format |
| Git | Version control |
| GitHub | Repository and collaboration |
| VS Code | Development environment |

## 6. Dataset Description

The project uses five source CSV datasets:

- orders.csv
- customers.csv
- products.csv
- payments.csv
- deliveries.csv

### Source Dataset Counts

| Dataset | Batch 1 | Batch 2 |
|---|---:|---:|
| Orders | 121,000 | 10,500 |
| Customers | 8,050 | 500 |
| Products | 606 | Reused from Batch 1 |
| Payments | 56,427 | 4,697 |
| Deliveries | 51,465 | 4,295 |

Batch 1 covers January to September 2026.

Batch 2 covers October 2026 and is used to demonstrate incremental processing and handling of overlapping records and schema changes.

These values represent source-file record counts, not final cleaned or integrated record counts.

## 7. System Architecture

The project follows this processing workflow:

**Source CSVs → PySpark Ingestion → Data Quality and Cleaning → Data Integration → Curated Parquet → SQL Validation → Power BI Analytics**

Rejected records are stored separately with their corresponding rejection reasons.

The architecture supports traceability from source data to analytical outputs.

## 8. Implementation

### 8.1 Data Ingestion

A SparkSession is created to initialize PySpark.

All five CSV datasets are loaded using explicitly defined schemas.

The ingestion process examines:

- Column names
- Data types
- Source record counts
- Null values
- Dataset structure

### 8.2 Data Quality and Cleaning

The data quality stage identifies:

- Missing required values
- Duplicate business keys
- Invalid numerical values
- Invalid quantities
- Invalid unit prices
- Invalid discounts
- Malformed dates
- Inconsistent categories

Clean records are separated from rejected records.

Each rejected record should retain a reason explaining why it failed validation.

### 8.3 Data Integration

The cleaned datasets are integrated using appropriate business keys.

Orders are joined with customer and product information.

Payment and delivery datasets are also integrated.

The workflow checks unmatched records and prevents one-to-many joins from unintentionally multiplying order records.

Missing payment or delivery information is retained as an exception instead of being silently discarded.

### 8.4 Business Calculations

The project uses the following financial calculations:

**Gross Amount = Quantity × Unit Price**

**Net Sales = Gross Amount − Discount**

The financial calculations are used for daily, monthly, category-wise and channel-wise analysis.

Payment amounts are analyzed separately from order-line sales to avoid double counting.

### 8.5 Business Analytics

The analytical outputs include:

- Daily revenue
- Monthly revenue
- Category performance
- Channel performance
- Top 10 products
- Top 10 customers
- Customer lifetime spend
- Repeat customers
- Payment summaries
- Delivery summaries

### 8.6 Window Functions

PySpark Window functions are used to perform advanced analytical operations.

The project includes:

- Product ranking within categories
- Customer ranking within cities
- Running daily revenue
- Latest order for each customer

The Window specification uses partitioning and ordering to calculate results within the appropriate groups.

### 8.7 Parquet Storage

Curated datasets are stored in Parquet format.

The storage process supports partitioning by order month where appropriate.

Read-back validation is used to check the stored schema, record counts and important financial values.

### 8.8 Performance Optimization

The project examines performance using Spark execution plans.

Optimization techniques include:

- Selecting only required columns
- Filtering data early
- Using broadcast joins for suitable small datasets
- Avoiding unnecessary shuffles
- Reviewing data skew
- Caching reusable DataFrames when beneficial

Performance improvements must be supported by actual execution measurements.

### 8.9 SQL Validation

SQL queries are used to independently verify:

- Duplicate records
- Missing values
- Unmatched records
- Revenue calculations
- Category-wise revenue
- Data reconciliation

The SQL results are compared with the corresponding PySpark outputs.

### 8.10 Power BI Visualization

Power BI connects to the curated analytical outputs.

The dashboard presents:

- Revenue overview
- Top products
- Top customers
- Payment analysis
- Delivery analysis

The dashboard converts processed data into understandable business information.

## 9. Data Reconciliation

Reconciliation checks are performed across the processing stages.

The checks include:

1. Source record counts
2. Accepted record counts
3. Rejected record counts
4. Duplicate record counts
5. Unmatched record counts
6. Join row counts
7. Financial reconciliation
8. Parquet read-back counts

The expected relationship is:

**Source Records = Accepted Records + Rejected Records**

This relationship should be evaluated using the project's actual validation rules and clearly defined record categories.

## 10. Batch Processing

The project contains two batches.

### Batch 1

Batch 1 is the initial processing batch covering January to September 2026.

### Batch 2

Batch 2 contains October 2026 data.

It is used to demonstrate incremental processing, overlapping order-line records, customer changes and optional schema evolution through the coupon_code column.

The business key for order lines is:

**order_id + product_id**

The pipeline should handle reruns without inserting duplicate output records.

## 11. Expected Project Outcomes

The project is designed to deliver:

- A PySpark-based data processing workflow
- Clean and rejected datasets
- Integrated analytical datasets
- Business metrics and Window function outputs
- Curated Parquet files
- SQL validation queries
- Reconciliation reports
- Power BI dashboards
- Technical documentation
- A repeatable processing workflow

## 12. Limitations

The accuracy and performance of the pipeline depend on source data quality, available computing resources and implementation choices.

Local execution may have resource limitations compared with a distributed production cluster.

Performance improvements must be evaluated using measured execution results.

## 13. Future Enhancements

Possible future enhancements include:

- Cloud-based data lake storage
- Automated scheduled pipeline execution
- Real-time streaming ingestion
- Advanced monitoring and alerting
- More advanced incremental processing
- Production-grade orchestration
- Automated data quality monitoring

## 14. Conclusion

The QuickCart project demonstrates an end-to-end data engineering workflow using PySpark, SQL and Power BI.

It covers the major stages of data engineering, including ingestion, cleaning, integration, analytics, storage, validation and visualization.

The project provides practical experience in handling multiple datasets, maintaining data quality, performing scalable transformations and presenting business insights.

---

**Project Name:** QuickCart – Large-Scale Data Processing Using PySpark

**Project Domain:** E-commerce Data Engineering and Analytics

**Development Tools:** VS Code, PySpark, SQL, Power BI and GitHub
