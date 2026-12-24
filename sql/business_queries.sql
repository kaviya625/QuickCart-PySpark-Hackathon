
-- =====================================================
-- QUICKCART HACKATHON
-- MEMBER 3: BUSINESS ANALYSIS QUERIES
-- =====================================================

USE quickcart;

-- 1. TOTAL SALES REVENUE

SELECT
    SUM(quantity * unit_price - discount) AS total_revenue
FROM orders;


-- 2. TOTAL NUMBER OF ORDERS

SELECT
    COUNT(DISTINCT order_id) AS total_orders
FROM orders;


-- 3. TOTAL NUMBER OF CUSTOMERS

SELECT
    COUNT(DISTINCT customer_id) AS total_customers
FROM customers;


-- 4. TOP 10 BEST-SELLING PRODUCTS

SELECT
    p.product_name,
    p.category,
    SUM(o.quantity) AS total_quantity_sold,
    SUM(o.quantity * o.unit_price - o.discount) AS total_revenue
FROM orders o
JOIN products p
    ON o.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category
ORDER BY total_quantity_sold DESC
LIMIT 10;


-- 5. SALES BY PRODUCT CATEGORY

SELECT
    p.category,
    SUM(o.quantity) AS total_quantity,
    SUM(o.quantity * o.unit_price - o.discount) AS total_sales
FROM orders o
JOIN products p
    ON o.product_id = p.product_id
GROUP BY p.category
ORDER BY total_sales DESC;


-- 6. SALES BY CITY

SELECT
    city,
    SUM(quantity * unit_price - discount) AS total_sales
FROM orders
GROUP BY city
ORDER BY total_sales DESC;


-- 7. SALES BY SALES CHANNEL

SELECT
    channel,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity * unit_price - discount) AS total_sales
FROM orders
GROUP BY channel
ORDER BY total_sales DESC;


-- 8. TOP 10 CUSTOMERS BY SPENDING

SELECT
    c.customer_id,
    c.customer_name,
    SUM(o.quantity * o.unit_price - o.discount) AS total_spending
FROM customers c
JOIN orders o
    ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.customer_name
ORDER BY total_spending DESC
LIMIT 10;


-- 9. MONTHLY SALES

SELECT
    DATE_FORMAT(
        STR_TO_DATE(order_date, '%d-%b-%Y'),
        '%Y-%m'
    ) AS sales_month,
    SUM(quantity * unit_price - discount) AS monthly_revenue
FROM orders
WHERE STR_TO_DATE(order_date, '%d-%b-%Y') IS NOT NULL
GROUP BY sales_month
ORDER BY sales_month;


-- 10. PAYMENT STATUS SUMMARY

SELECT
    payment_status,
    COUNT(*) AS total_payments
FROM payments
GROUP BY payment_status;


-- 11. DELIVERY STATUS SUMMARY

SELECT
    delivery_status,
    COUNT(*) AS total_deliveries
FROM deliveries
GROUP BY delivery_status;


-- 12. AVERAGE ORDER VALUE

SELECT
    SUM(quantity * unit_price - discount)
    / NULLIF(COUNT(DISTINCT order_id), 0) AS average_order_value
FROM orders;


-- 13. CUSTOMER SEGMENT ANALYSIS

SELECT
    c.customer_segment,
    COUNT(DISTINCT c.customer_id) AS total_customers,
    SUM(o.quantity * o.unit_price - o.discount) AS total_revenue
FROM customers c
JOIN orders o
    ON c.customer_id = o.customer_id
GROUP BY c.customer_segment
ORDER BY total_revenue DESC;


-- 14. PRODUCTS WITH LOW SALES

SELECT
    p.product_name,
    p.category,
    COALESCE(SUM(o.quantity), 0) AS units_sold
FROM products p
LEFT JOIN orders o
    ON p.product_id = o.product_id
GROUP BY p.product_id, p.product_name, p.category
ORDER BY units_sold ASC
LIMIT 10;


-- 15. BUSINESS ANALYSIS COMPLETED

SELECT 'QuickCart Business Analysis Completed' AS message;
