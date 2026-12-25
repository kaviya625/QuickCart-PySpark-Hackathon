# SCHEMA VALIDATION REPORT

## Project Information
Project: QuickCart – Large-Scale Data Processing Using PySpark
Mission: Mission 1 – Distributed Data Ingestion

## 1. Objective

The objective is to define and validate explicit schemas for all
five QuickCart datasets using PySpark.

Schema validation ensures that incoming data follows an expected
structure and that columns use suitable data types.

## 2. Expected Schemas

### Orders
- order_id: String
- order_date: Date
- customer_id: String
- product_id: String
- quantity: Integer
- unit_price: Decimal
- discount: Decimal
- channel: String
- city: String

### Customers
- customer_id: String
- customer_name: String
- email: String
- city: String
- customer_segment: String
- registration_date: Date

### Products
- product_id: String
- product_name: String
- category: String
- brand: String
- list_price: Decimal
- active_flag: String

### Payments
- payment_id: String
- order_id: String
- payment_date: Date
- payment_method: String
- payment_amount: Decimal
- payment_status: String

### Deliveries
- delivery_id: String
- order_id: String
- dispatch_date: Date
- delivery_date: Date
- delivery_status: String
- courier_partner: String

## 3. Validation Rules

1. Required columns must exist.
2. Column names must match the expected source structure.
3. Business keys must not be treated as numeric measures.
4. Quantity must be an integer.
5. Financial columns must use suitable numeric types.
6. Date fields must be parsed into valid date values.
7. Invalid conversions must be identified.
8. Unexpected columns must be documented.
9. Missing columns must be reported.

## 4. Batch Compatibility

Batch 2 introduces an optional coupon_code column in orders.csv.

The ingestion process must support this schema evolution.

The coupon_code field should be nullable for older Batch 1
records because that column does not exist in the original
Batch 1 source.

Batch 2 reuses the Batch 1 product master.

## 5. Schema Validation Approach

The pipeline will use explicit PySpark StructType schemas.

The validation process will compare the incoming CSV headers
against the expected column definitions.

Invalid date and numeric conversions will be handled through
the data-quality and quarantine stages.

## 6. Expected Outcome

All five datasets should have a documented schema contract.

Schema mismatches and optional-column differences must be
identified before downstream processing.

## 7. Conclusion

Explicit schema validation improves data consistency,
processing reliability and compatibility between batches.

Final validation status will be based on actual Spark execution.
