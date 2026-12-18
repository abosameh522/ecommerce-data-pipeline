-- Core Warehouse Analytics Queries
-- Note: item_revenue excludes freight; gross_revenue = item_revenue + freight_value.
-- Only delivered orders are loaded into the fact tables.

-- 1. Total item revenue, freight revenue, and gross revenue
SELECT SUM(total_amount) AS total_item_revenue,
       SUM(freight_value) AS total_freight_revenue,
       SUM(total_amount + freight_value) AS total_gross_revenue
FROM fact_orders;

-- 2. Distinct delivered orders
SELECT COUNT(DISTINCT order_id) AS total_orders FROM fact_orders;

-- 3. Average order value (item revenue and gross revenue)
WITH order_totals AS (
    SELECT order_id,
           SUM(total_amount) AS order_amount,
           SUM(total_amount + freight_value) AS gross_order_amount
    FROM fact_orders
    GROUP BY order_id
)
SELECT ROUND(AVG(order_amount), 2) AS average_order_value,
       ROUND(AVG(gross_order_amount), 2) AS average_gross_order_value
FROM order_totals;

-- 4. Monthly sales & SLA summary
SELECT month, orders, items_sold, item_revenue, freight_revenue, avg_delivery_days, late_delivery_rate_pct
FROM monthly_sales_summary
ORDER BY month;

-- 5. Top 10 products by units sold
SELECT product_id, category, units_sold, item_revenue
FROM product_sales_summary
ORDER BY units_sold DESC, product_id
LIMIT 10;

-- 6. Top 10 customers by item revenue
SELECT customer_unique_id, orders, item_revenue, gross_revenue
FROM customer_order_summary
ORDER BY item_revenue DESC, customer_unique_id
LIMIT 10;

-- 7. Revenue by product category
SELECT p.category,
       COUNT(DISTINCT f.order_id) AS orders,
       SUM(f.total_amount) AS item_revenue,
       SUM(f.freight_value) AS freight_revenue
FROM fact_orders f
JOIN dim_products p ON p.product_key = f.product_key
GROUP BY p.category
ORDER BY item_revenue DESC;

-- 8. Top 10 repeat customers
SELECT customer_unique_id, orders, item_revenue
FROM customer_order_summary
WHERE orders > 1
ORDER BY orders DESC, item_revenue DESC
LIMIT 10;

-- 9. Payment method summary with installments
SELECT payment_type, transactions, total_payment_amount, avg_payment_amount, avg_installments
FROM payment_method_summary
ORDER BY total_payment_amount DESC;

-- 10. Delivery SLA by state (minimum 100 orders)
SELECT state, total_orders, late_orders, late_delivery_rate_pct, avg_delivery_days, avg_delay_vs_estimate_days
FROM delivery_sla_summary
WHERE total_orders >= 100
ORDER BY late_delivery_rate_pct DESC;
