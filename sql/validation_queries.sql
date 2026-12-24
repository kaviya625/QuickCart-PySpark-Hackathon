
-- =====================================================
-- QUICKCART HACKATHON
-- MEMBER 3: DATA VALIDATION
-- =====================================================

USE quickcart;

-- 1. TOTAL RECORD COUNT

SELECT 'Customers' AS table_name, COUNT(*) AS total_records
FROM customers
UNION ALL
SELECT 'Orders', COUNT(*) FROM orders
UNION ALL
SELECT 'Products', COUNT(*) FROM products
UNION ALL
SELECT 'Payments', COUNT(*) FROM payments
UNION ALL
SELECT 'Deliveries', COUNT(*) FROM deliveries;


-- 2. CHECK DUPLICATE CUSTOMER IDs

SELECT customer_id, COUNT(*) AS duplicate_count
FROM customers
GROUP BY customer_id
HAVING COUNT(*) > 1;


-- 3. CHECK DUPLICATE ORDER IDs

SELECT order_id, COUNT(*) AS duplicate_count
FROM orders
GROUP BY order_id
HAVING COUNT(*) > 1;


-- 4. CHECK DUPLICATE PRODUCT IDs

SELECT product_id, COUNT(*) AS duplicate_count
FROM products
GROUP BY product_id
HAVING COUNT(*) > 1;


-- 5. CHECK DUPLICATE PAYMENT IDs

SELECT payment_id, COUNT(*) AS duplicate_count
FROM payments
GROUP BY payment_id
HAVING COUNT(*) > 1;


-- 6. CHECK DUPLICATE DELIVERY IDs

SELECT delivery_id, COUNT(*) AS duplicate_count
FROM deliveries
GROUP BY delivery_id
HAVING COUNT(*) > 1;


-- 7. CHECK NULL PRIMARY KEYS

SELECT 'Customers' AS table_name, COUNT(*) AS null_ids
FROM customers WHERE customer_id IS NULL
UNION ALL
SELECT 'Orders', COUNT(*) FROM orders WHERE order_id IS NULL
UNION ALL
SELECT 'Products', COUNT(*) FROM products WHERE product_id IS NULL
UNION ALL
SELECT 'Payments', COUNT(*) FROM payments WHERE payment_id IS NULL
UNION ALL
SELECT 'Deliveries', COUNT(*) FROM deliveries WHERE delivery_id IS NULL;


-- 8. CHECK INVALID ORDER QUANTITIES

SELECT *
FROM orders
WHERE quantity IS NULL OR quantity <= 0;


-- 9. CHECK INVALID UNIT PRICES

SELECT *
FROM orders
WHERE unit_price IS NULL OR unit_price < 0;


-- 10. CHECK INVALID DISCOUNTS

SELECT *
FROM orders
WHERE discount IS NULL OR discount < 0;


-- 11. CHECK ORDERS WITHOUT CUSTOMERS

SELECT o.order_id, o.customer_id
FROM orders o
LEFT JOIN customers c
ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;


-- 12. CHECK ORDERS WITHOUT PRODUCTS

SELECT o.order_id, o.product_id
FROM orders o
LEFT JOIN products p
ON o.product_id = p.product_id
WHERE p.product_id IS NULL;


-- 13. CHECK PAYMENTS WITHOUT MATCHING ORDERS

SELECT p.payment_id, p.order_id
FROM payments p
LEFT JOIN orders o
ON p.order_id = o.order_id
WHERE o.order_id IS NULL;


-- 14. CHECK DELIVERIES WITHOUT MATCHING ORDERS

SELECT d.delivery_id, d.order_id
FROM deliveries d
LEFT JOIN orders o
ON d.order_id = o.order_id
WHERE o.order_id IS NULL;


-- 15. PAYMENT STATUS VALIDATION

SELECT payment_status, COUNT(*) AS total_records
FROM payments
GROUP BY payment_status;


-- 16. DELIVERY STATUS VALIDATION

SELECT delivery_status, COUNT(*) AS total_records
FROM deliveries
GROUP BY delivery_status;


-- 17. CHECK NULL VALUES IN IMPORTANT FIELDS

SELECT
    SUM(customer_name IS NULL) AS null_customer_names,
    SUM(email IS NULL) AS null_emails,
    SUM(city IS NULL) AS null_cities
FROM customers;


-- 18. VALIDATION COMPLETED

SELECT 'QuickCart Data Validation Completed' AS result;
