# QUICKCART – TEST RESULTS AND VALIDATION REPORT

## 1. Introduction

This document describes the testing approach used to validate the QuickCart data engineering workflow.

The project uses PySpark to process source datasets and perform data cleaning, integration and analytics.

Testing is performed using small sample datasets to validate important business rules and processing behavior.

## 2. Testing Objectives

The main testing objectives are:

- Validate sales calculations.
- Verify aggregation results.
- Detect null values.
- Identify duplicate records.
- Validate numerical fields.
- Identify malformed dates.
- Verify clean and rejected record separation.
- Validate customer and product joins.
- Identify unmatched records.
- Prevent unintended row multiplication.
- Verify missing payment handling.

## 3. Test Files

| Test File | Purpose |
|---|---|
| test_aggregations.py | Sales calculations and revenue aggregations |
| test_data_quality.py | Nulls, duplicates, invalid values and dates |
| test_joins.py | Joins, unmatched records and row multiplication |

## 4. Aggregation Test Cases

| Test ID | Test Scenario | Expected Result |
|---|---|---|
| AGG-01 | Gross amount calculation | Quantity multiplied by unit price |
| AGG-02 | Net sales calculation | Gross amount minus discount |
| AGG-03 | Total revenue | Sum of net sales |
| AGG-04 | Category-wise revenue | Correct revenue per category |
| AGG-05 | Daily revenue | Correct revenue per date |

## 5. Data Quality Test Cases

| Test ID | Test Scenario | Expected Result |
|---|---|---|
| DQ-01 | Null customer detection | Missing customer identified |
| DQ-02 | Duplicate detection | Duplicate business key identified |
| DQ-03 | Duplicate removal | One record retained per business key |
| DQ-04 | Invalid quantity | Zero and negative quantities rejected |
| DQ-05 | Invalid unit price | Zero and negative prices rejected |
| DQ-06 | Invalid discount | Negative or excessive discounts rejected |
| DQ-07 | Malformed date | Invalid date identified |
| DQ-08 | Clean and rejected separation | Records separated correctly |

## 6. Data Integration Test Cases

| Test ID | Test Scenario | Expected Result |
|---|---|---|
| JOIN-01 | Customer left join | All original orders retained |
| JOIN-02 | Unmatched customer detection | Missing customer identified |
| JOIN-03 | Product join | Product information integrated |
| JOIN-04 | Order count preservation | No unintended row multiplication |
| JOIN-05 | Payment aggregation | Multiple payments summarized before joining |
| JOIN-06 | Missing payment | Order retained even without payment |

## 7. Test Execution Instructions

Run the following commands from the project root directory after installing the project dependencies.

Install pytest if it is not already installed:

```bash
pip install pytest
```

Run aggregation tests:

```bash
pytest tests/test_aggregations.py -v
```

Run data quality tests:

```bash
pytest tests/test_data_quality.py -v
```

Run integration tests:

```bash
pytest tests/test_joins.py -v
```

Run all test files together:

```bash
pytest tests/ -v
```

## 8. Expected Validation Behavior

The tests use controlled sample records with known expected results.

A test passes when the actual PySpark result matches the expected result.

A test fails when the result does not satisfy the assertion.

The test output should be reviewed for errors, failed assertions and Spark environment issues.

## 9. Test Results Record

The following table must be completed using the actual pytest execution output.

| Test File | Total Tests | Passed | Failed | Execution Status |
|---|---:|---:|---:|---|
| test_aggregations.py | 5 | To be recorded | To be recorded | To be verified |
| test_data_quality.py | 8 | To be recorded | To be recorded | To be verified |
| test_joins.py | 6 | To be recorded | To be recorded | To be verified |
| **Total** | **19** | **To be recorded** | **To be recorded** | **To be verified** |

## 10. Conclusion

The QuickCart testing suite is designed to validate the main data processing rules used in the project.

It covers business calculations, data quality checks, record separation, data integration and join behavior.

These tests provide a foundation for checking the correctness of the processing logic before validating the complete source datasets.

Final test results must be recorded after executing the test suite in the configured project environment.
