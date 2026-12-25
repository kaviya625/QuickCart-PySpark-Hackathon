# BUSINESS METRICS AND ANALYTICS REPORT

## Project Details

Project Name: QuickCart – Large-Scale Data Processing Using PySpark
Hackathon: Real-Time Model Hackathon – Day 05
Module: Business Analytics
Technology: Python, PySpark, Spark SQL

---

## 1. Introduction

QuickCart generates large amounts of transaction data
through its website and mobile application.

The purpose of business analytics is to transform
cleaned and integrated transaction data into meaningful
information that supports business decisions.

PySpark DataFrames and aggregation functions are used
to calculate sales, customer, product, payment and
delivery metrics.

## 2. Objective

The analytics module provides:

1. Daily sales performance.
2. Monthly sales performance.
3. Category-wise revenue.
4. Channel-wise revenue.
5. Top-selling products.
6. Top customers by city.
7. Customer lifetime spend.
8. Repeat customer analysis.
9. Payment performance.
10. Delivery performance.

## 3. Financial Calculation Rules

All sales calculations use validated order-line records.

### Gross Amount

gross_amount = quantity * unit_price

### Discount Amount

discount_amount = discount

### Net Sales

net_sales = gross_amount - discount_amount

The discount must be greater than or equal to zero
and must not exceed the gross line amount.

Invalid financial records are excluded from accepted
sales calculations and retained in the rejection output.

Payment amounts are not treated as order-line revenue.

## 4. Sales Analytics

### 4.1 Daily Sales

Daily sales summarize net revenue by order date.

Grouping column:
order_date

Measure:
SUM(net_sales)

Business purpose:

- Monitor daily revenue.
- Identify sales trends.
- Compare daily performance.
- Detect unusual revenue changes.

Output:

outputs/curated/daily_sales/

### 4.2 Monthly Sales

Monthly sales summarize revenue by calendar month.

Grouping column:
order_month

Measure:
SUM(net_sales)

Business purpose:

- Compare monthly performance.
- Identify seasonal trends.
- Support monthly business reporting.
- Track revenue growth.

Output:

outputs/curated/monthly_sales/

### 4.3 Category Performance

Category performance calculates revenue for each
product category.

Grouping column:
category

Measures:
- Total quantity sold.
- Gross sales.
- Total discount.
- Net sales.

Business purpose:

Identify high-performing and low-performing
product categories.

Output:

outputs/curated/category_performance/

### 4.4 Channel Performance

Channel performance compares revenue generated
through different sales channels.

Grouping column:
channel

Measures:
- Order-line count.
- Quantity sold.
- Net sales.

Business purpose:

Understand the contribution of website and mobile
sales channels.

Output:

outputs/curated/channel_performance/

## 5. Product Analytics

Product analytics identifies products with the
highest sales performance.

Measures include:

- Product ID.
- Product name.
- Category.
- Total quantity sold.
- Total net sales.

The top 10 products are identified within each
product category.

Output:

outputs/curated/top_products/

## 6. Customer Analytics

### 6.1 Customer Lifetime Spend

Customer lifetime spend is calculated by grouping
eligible net sales by customer_id.

Measures include:

- Customer ID.
- Total orders.
- Total quantity purchased.
- Total net sales.
- Latest order date.

Output:

outputs/curated/customer_lifetime_spend/

### 6.2 Repeat Customers

A repeat customer is identified using the number
of distinct qualifying orders.

Customers with more than one qualifying order
are classified as repeat customers.

The order count is calculated using distinct order IDs,
not the number of order-line records.

### 6.3 Top Customers by City

Customers are ranked within each city based on
their total net sales.

The top 10 customers per city are identified.

Output:

outputs/curated/top_customers/

## 7. Payment Analytics

Payment analytics examines payment transactions
independently from order-line sales calculations.

Metrics include:

- Payment method.
- Payment status.
- Total payment amount.
- Number of payment transactions.
- Orders without payment records.
- Unmatched payment records.

Output:

outputs/curated/payment_summary/

Multiple payment attempts are not automatically
treated as separate orders.

## 8. Delivery Analytics

Delivery analytics examines the delivery lifecycle.

Delivery duration is calculated as:

delivery_duration_days =
delivery_date - dispatch_date

The report includes:

- Delivery status.
- Courier partner.
- Number of deliveries.
- Average delivery duration.
- Missing delivery records.
- Invalid delivery dates.

Output:

outputs/curated/delivery_summary/

Records with invalid or missing dates are handled
separately instead of being assigned incorrect
delivery durations.

## 9. Business Validation

The analytics module maintains the following controls:

1. Sales totals are calculated from accepted order lines.
2. Customer totals are grouped by customer ID.
3. Repeat customers are counted using distinct orders.
4. Product revenue is reconciled with sales totals.
5. Category totals are checked against overall revenue.
6. Channel totals are checked against overall revenue.
7. Payment totals are kept separate from net sales.
8. Delivery metrics exclude invalid date calculations.

## 10. Output Summary

| Analytics | Output Directory |
|---|---|
| Daily Sales | outputs/curated/daily_sales/ |
| Monthly Sales | outputs/curated/monthly_sales/ |
| Category Performance | outputs/curated/category_performance/ |
| Channel Performance | outputs/curated/channel_performance/ |
| Top Products | outputs/curated/top_products/ |
| Top Customers | outputs/curated/top_customers/ |
| Customer Lifetime Spend | outputs/curated/customer_lifetime_spend/ |
| Payment Summary | outputs/curated/payment_summary/ |
| Delivery Summary | outputs/curated/delivery_summary/ |

## 11. Conclusion

The business analytics module converts QuickCart's
cleaned and integrated data into actionable business
information.

It provides management with visibility into revenue,
product performance, customer behaviour, payment
activity and delivery operations.

The separation of transaction-level sales, payment
analysis and delivery analysis protects the accuracy
of business metrics.
