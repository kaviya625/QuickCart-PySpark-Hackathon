# MULTI-SOURCE JOIN ANALYSIS REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Multi-Source Data Integration
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

QuickCart maintains business information in separate
datasets for orders, customers, products, payments
and deliveries.

Each dataset contains a different part of the
e-commerce transaction lifecycle.

To generate meaningful business insights, these
datasets must be integrated using their common
business keys.

The integration process uses PySpark DataFrame joins
while maintaining the original transaction grain.

## 2. Objective

The objectives of multi-source integration are:

1. Combine order information with customer details.
2. Add product information to order transactions.
3. Integrate payment information.
4. Integrate delivery information.
5. identify unmatched records.
6. Prevent unexpected row multiplication.
7. Maintain accurate transaction-level sales values.

## 3. Source Datasets

| Dataset | Purpose | Primary Key |
|---|---|---|
| Orders | Order-line transactions | order_id + product_id |
| Customers | Customer information | customer_id |
| Products | Product information | product_id |
| Payments | Payment transactions | payment_id |
| Deliveries | Delivery transactions | delivery_id |

## 4. Integration Relationships

### 4.1 Orders and Customers

Join condition:

orders.customer_id = customers.customer_id

The customer dataset provides customer name, email,
city and customer segment information.

A left join preserves eligible order records even when
customer information is missing.

### 4.2 Orders and Products

Join condition:

orders.product_id = products.product_id

The product dataset provides product name, category,
brand and product information.

Unmatched product references are identified separately.

### 4.3 Orders and Payments

Join condition:

orders.order_id = payments.order_id

An order may have multiple payment attempts or
split-payment transactions.

Payment records are therefore summarized at the
appropriate order-level grain before being joined
to order-line analytics.

Payment details are also retained separately for
payment reconciliation.

### 4.4 Orders and Deliveries

Join condition:

orders.order_id = deliveries.order_id

An order can have multiple delivery records or events.

Delivery information is summarized at an appropriate
order-level grain before being joined to order-line
analytics.

Detailed delivery records remain available for
delivery analysis.

## 5. Join Strategy

The integration process uses left joins when the
business requirement is to retain the eligible
left-side transaction records.

Customer and product master data are validated
for duplicate business keys before joining.

Payment and delivery records are analyzed separately
because their relationship with an order may be
one-to-many.

This prevents unnecessary multiplication of order-line
records.

## 6. Join Cardinality and Row Multiplication

Row multiplication occurs when multiple records
from both sides of a join match the same key.

For example, if one order contains two order lines
and has two payment records, directly joining all
records using order_id can produce four combinations.

This can incorrectly increase the sales total.

The QuickCart integration design therefore maintains
the following grain:

- Order analytics: one row per order_id and product_id.
- Customer master: one valid row per customer_id.
- Product master: one valid row per product_id.
- Payment analytics: summarized at order level where
  appropriate.
- Delivery analytics: summarized at order level where
  appropriate.

## 7. Unmatched Record Identification

The integration process identifies:

| Scenario | Handling |
|---|---|
| Missing customer_id | Identify as a missing customer reference |
| Unknown customer_id | Preserve and report as unmatched |
| Missing product_id | Identify as a missing product reference |
| Unknown product_id | Preserve and report as unmatched |
| Order without payment | Retain and report |
| Order without delivery | Retain and report |
| Payment without matching order | Quarantine for investigation |
| Delivery without matching order | Quarantine for investigation |

Unmatched records are not silently discarded.

## 8. Integration Outputs

Integrated transaction data:

outputs/curated/integrated_orders/

Unmatched records:

outputs/rejected/unmatched_records/

Join analysis:

reports/join_analysis_report.md

## 9. Validation

The following checks are used:

1. Compare the eligible order-line count before
   and after customer integration.
2. Compare the eligible order-line count before
   and after product integration.
3. Identify duplicate dimension keys.
4. Identify unmatched customer and product keys.
5. Compare payment and delivery record counts
   before and after summarization.
6. Verify that sales totals are not inflated.
7. Confirm that unmatched orders remain available.

## 10. Business Benefits

Correct integration provides a unified view of:

- Customer purchases.
- Product performance.
- Payment activity.
- Delivery performance.
- Order-level revenue.

It also prevents incorrect business decisions caused
by duplicate joins or missing reference information.

## 11. Conclusion

Multi-source integration combines QuickCart's separate
business datasets into a consistent analytical structure.

By validating keys, selecting suitable join strategies
and controlling one-to-many relationships, the pipeline
maintains transaction accuracy and supports reliable
downstream analytics.
