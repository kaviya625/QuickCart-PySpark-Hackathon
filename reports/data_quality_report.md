# DATA QUALITY AND CLEANSING REPORT

## Project Information
Project: QuickCart – Large-Scale Data Processing Using PySpark
Mission: Mission 2 – Data Quality and Cleansing

## 1. Objective

The objective is to identify and handle missing values,
duplicate records, invalid numeric values, malformed dates
and unexpected categories using PySpark DataFrames.

Valid records will be separated from rejected records.

## 2. Data Quality Rules

| Rule ID | Validation Rule |
|---|---|
| DQ-01 | Required business keys must be present |
| DQ-02 | Quantity must be a positive integer |
| DQ-03 | Unit price must be greater than zero |
| DQ-04 | Discount cannot be negative |
| DQ-05 | Discount cannot exceed gross line amount |
| DQ-06 | Dates must be valid |
| DQ-07 | Duplicate business keys must be investigated |
| DQ-08 | Unexpected categories must be identified |
| DQ-09 | Unknown customer references must be identified |
| DQ-10 | Unknown product references must be identified |

## 3. Numeric Validation

Quantity must be greater than zero.

Unit price must be greater than zero.

Gross amount is calculated as:

gross_amount = quantity * unit_price

Discount must satisfy:

0 <= discount <= gross_amount

Net sales is calculated as:

net_sales = gross_amount - discount

## 4. Date Validation

The orders dataset contains multiple valid date formats:

- yyyy-MM-dd
- dd/MM/yyyy
- dd-MMM-yyyy
- yyyy/MM/dd

Malformed date values must be quarantined.

Valid alternate date formats must be parsed and standardized
rather than incorrectly rejected.

## 5. Standardization

The pipeline will standardize:

- Channel names.
- City names.
- Product categories.
- Customer segments.
- Leading and trailing spaces.
- Inconsistent letter casing.

Unexpected values will be identified separately.

## 6. Clean and Rejected Records

Clean records will be stored under:

outputs/cleaned/

Rejected records will be stored under:

outputs/rejected/invalid_records/

Each rejected record must contain a rejection_reason
or quality_issue field.

## 7. Quality Summary

The pipeline will produce counts for:

- Source records.
- Accepted records.
- Rejected records.
- Records with missing keys.
- Records with invalid numeric values.
- Records with malformed dates.
- Records with unexpected categories.

A record with multiple issues must not be counted as
multiple unique rejected records.

## 8. Conclusion

Data-quality processing ensures that unreliable records
do not silently affect business metrics.

All rejected records must remain available for investigation
and reconciliation.
