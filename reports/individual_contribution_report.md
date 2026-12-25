# INDIVIDUAL TEAM CONTRIBUTION REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Team Size: 4 Members
Technology: Python, PySpark, Git, GitHub

---

## 1. Introduction

The QuickCart project is a collaborative data
engineering assignment involving distributed
data processing using PySpark.

The work is divided among four team members
to distribute responsibilities across ingestion,
data quality, integration, analytics and storage.

Each member contributes to the implementation,
testing, documentation and final demonstration.

## 2. Team Work Distribution

### MEMBER 1 – DATA GENERATION AND INGESTION

Primary responsibility:

Source data preparation and distributed ingestion.

Tasks:

1. Inspect the supplied datasets.
2. Understand the five source schemas.
3. Prepare or validate dataset-generation logic.
4. Configure the SparkSession.
5. Read CSV datasets using PySpark.
6. Define explicit schemas.
7. Validate column names and data types.
8. Generate source profiling information.
9. Document ingestion results.

Assigned directories:

data/
schemas/
src/ingestion/
reports/source_profiling_report.md
reports/schema_validation_report.md

### MEMBER 2 – DATA QUALITY AND CLEANSING

Primary responsibility:

Data-quality validation and transformation.

Tasks:

1. Identify missing values.
2. Detect duplicate business keys.
3. Validate numeric fields.
4. Parse and standardize dates.
5. Identify malformed records.
6. Standardize categories and text fields.
7. Separate clean and rejected records.
8. Generate rejection reasons.
9. Document data-quality rules.

Assigned directories:

src/quality/
src/transformation/
outputs/cleaned/
outputs/rejected/
reports/data_quality_report.md
reports/duplicate_analysis_report.md

### MEMBER 3 – DATA INTEGRATION AND ANALYTICS

Primary responsibility:

Multi-source integration and business analytics.

Tasks:

1. Integrate orders with customers.
2. Integrate orders with products.
3. Integrate payment information.
4. Integrate delivery information.
5. Identify unmatched references.
6. Prevent join row multiplication.
7. Calculate gross amount and net sales.
8. Generate daily and monthly sales.
9. Generate category and channel analytics.
10. Implement Window functions.
11. Generate customer and product rankings.

Assigned directories:

src/integration/
src/analytics/
src/window_functions/
reports/join_analysis_report.md
reports/business_metrics_report.md
reports/window_function_report.md

### MEMBER 4 – STORAGE, PERFORMANCE AND RECONCILIATION

Primary responsibility:

Output storage, performance investigation
and pipeline validation.

Tasks:

1. Write curated data to Parquet.
2. Read Parquet outputs.
3. Configure partitioning.
4. Inspect Spark execution plans.
5. Investigate join performance.
6. Examine data skew.
7. Evaluate caching and broadcast joins.
8. Perform record-count reconciliation.
9. Perform financial reconciliation.
10. Investigate rerun behaviour.
11. Coordinate final pipeline execution.

Assigned directories:

src/storage/
src/performance/
src/reconciliation/
src/utils/
reports/performance_optimization_report.md
reports/parquet_storage_report.md
reports/reconciliation_report.md

## 3. Shared Team Responsibilities

All four members participate in:

- GitHub collaboration.
- Code review.
- Integration testing.
- Debugging.
- Documentation review.
- Business-rule verification.
- Final project validation.
- Demonstration preparation.

## 4. GitHub Collaboration

The team maintains a shared repository.

Each member contributes through meaningful commits
and changes related to their assigned modules.

The contribution record includes:

- GitHub username.
- Assigned module.
- Files created or modified.
- Commit history.
- Pull requests or reviewed changes.
- Completed responsibilities.

## 5. Integration Strategy

The modules are integrated in the following order:

1. Ingestion.
2. Schema validation.
3. Data quality.
4. Data cleaning.
5. Data integration.
6. Business analytics.
7. Window functions.
8. Parquet storage.
9. Performance optimization.
10. Reconciliation.

The team validates module compatibility before
combining the complete pipeline.

## 6. Knowledge Sharing

Every member should understand the overall workflow,
not only their assigned module.

Each member should be able to explain:

- The purpose of their module.
- The input datasets.
- The output datasets.
- The PySpark functions used.
- The business rules applied.
- The validation performed.
- The problems encountered and their solutions.

## 7. Conclusion

The four-member work distribution separates
major technical responsibilities while maintaining
shared ownership of the complete QuickCart project.

This approach supports parallel development,
clear accountability and coordinated integration.

Individual contributions are supported by the
actual repository history and completed work.
