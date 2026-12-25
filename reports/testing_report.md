# TESTING AND VALIDATION REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Pipeline Testing and Validation
Technology: Python, PySpark, Pytest

---

## 1. Introduction

Testing is an essential part of the QuickCart
data engineering pipeline.

Each processing module must be validated to ensure
that it produces correct and consistent results.

The testing module covers ingestion, schema validation,
data quality, transformations, joins, analytics,
Parquet storage, reconciliation and incremental loading.

## 2. Testing Objectives

1. Verify source-data ingestion.
2. Validate expected schemas.
3. Check data-quality rules.
4. Verify duplicate detection.
5. Validate sales calculations.
6. Test join relationships.
7. Verify Window function outputs.
8. Validate Parquet read and write operations.
9. Check reconciliation logic.
10. Verify incremental processing behaviour.

## 3. Unit Testing

Unit testing validates individual functions
independently.

Examples include:

- Numeric validation.
- Date parsing.
- Duplicate identification.
- Sales calculation.
- Data standardization.
- Business-key comparison.

Each test uses controlled input records
and verifies the expected output.

## 4. Integration Testing

Integration testing validates the interaction
between multiple pipeline modules.

The following combinations are tested:

- Ingestion with schema validation.
- Data quality with transformation.
- Customer integration with orders.
- Product integration with orders.
- Payment and delivery integration.
- Analytics with accepted order lines.
- Parquet storage with curated DataFrames.
- Incremental loading with existing output.

## 5. Test Cases

### TC-01 – Source Ingestion

Verify that the five source datasets can be read
using the configured file paths and schemas.

Expected behaviour:

DataFrames are created with the required columns.

### TC-02 – Schema Validation

Verify required columns and expected data types.

Expected behaviour:

Missing columns and incompatible schemas
are identified.

### TC-03 – Null Validation

Verify that missing required business keys
are detected.

Expected behaviour:

Invalid records are identified and assigned
appropriate rejection reasons.

### TC-04 – Numeric Validation

Verify:

- Quantity greater than zero.
- Unit price greater than zero.
- Discount greater than or equal to zero.
- Discount not greater than gross amount.

Expected behaviour:

Invalid numeric records are rejected.

### TC-05 – Date Validation

Verify supported date formats and malformed dates.

Expected behaviour:

Valid dates are standardized and invalid dates
are quarantined.

### TC-06 – Duplicate Detection

Verify exact and conflicting duplicate order-line keys.

Expected behaviour:

Duplicate categories are identified correctly.

### TC-07 – Sales Calculation

Verify:

gross_amount = quantity * unit_price

net_sales = gross_amount - discount

Expected behaviour:

Financial calculations follow the defined rules.

### TC-08 – Join Validation

Verify customer, product, payment and delivery joins.

Expected behaviour:

Unmatched records are identified and unexpected
row multiplication is prevented.

### TC-09 – Window Functions

Verify product ranking, customer ranking,
running revenue and latest customer orders.

Expected behaviour:

Results follow the configured partitioning
and ordering rules.

### TC-10 – Parquet Storage

Write and read a curated DataFrame.

Expected behaviour:

Schema, row count and financial totals remain
consistent.

### TC-11 – Reconciliation

Compare source, accepted, rejected and output records.

Expected behaviour:

Differences are explained by documented
data-quality or transformation rules.

### TC-12 – Incremental Processing

Process the same batch more than once.

Expected behaviour:

Repeated processing does not create duplicate
logical business records.

## 6. Test Files

| Test File | Responsibility |
|---|---|
| test_ingestion.py | Source ingestion |
| test_schema_validation.py | Schema validation |
| test_data_quality.py | Data-quality rules |
| test_duplicates.py | Duplicate detection |
| test_transformations.py | Transformation correctness |
| test_joins.py | Join correctness |
| test_window_functions.py | Window calculations |
| test_parquet_storage.py | Parquet read/write |
| test_reconciliation.py | Reconciliation checks |
| test_incremental_loading.py | Incremental processing |

## 7. Testing Principles

Tests use small controlled datasets wherever
possible to make expected results easy to verify.

Financial calculations use known input values.

Join tests include one-to-one and one-to-many
relationships.

Incremental tests include both new records
and previously processed records.

A test is considered successful only when
its actual output matches its expected result.

## 8. Conclusion

The testing framework provides validation
for every major stage of the QuickCart pipeline.

It helps detect incorrect calculations,
schema problems, duplicate records, join errors
and storage inconsistencies before final outputs
are used for business reporting.
