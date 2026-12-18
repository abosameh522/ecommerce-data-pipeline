CREATE OR REPLACE VIEW monthly_sales_summary AS
SELECT date_trunc('month', d.full_date)::date AS month,
       COUNT(DISTINCT f.order_id) AS orders,
       SUM(f.quantity) AS items_sold,
       SUM(f.total_amount) AS item_revenue,
       SUM(f.freight_value) AS freight_revenue,
       SUM(f.total_amount + f.freight_value) AS gross_revenue,
       ROUND(AVG(f.delivery_days), 2) AS avg_delivery_days,
       ROUND(
           100.0 * COUNT(*) FILTER (WHERE f.is_late_delivery IS TRUE)
           / NULLIF(COUNT(*) FILTER (WHERE f.is_late_delivery IS NOT NULL), 0),
           2
       ) AS late_delivery_rate_pct
FROM fact_orders f
JOIN dim_date d ON d.date_key = f.date_key
GROUP BY 1;

CREATE OR REPLACE VIEW customer_order_summary AS
SELECT c.customer_unique_id,
       COUNT(DISTINCT f.order_id) AS orders,
       SUM(f.total_amount) AS item_revenue,
       SUM(f.freight_value) AS freight_revenue,
       SUM(f.total_amount + f.freight_value) AS gross_revenue
FROM fact_orders f
JOIN dim_customers c ON c.customer_key = f.customer_key
GROUP BY c.customer_unique_id;

CREATE OR REPLACE VIEW product_sales_summary AS
SELECT p.product_id,
       p.category,
       SUM(f.quantity) AS units_sold,
       SUM(f.total_amount) AS item_revenue,
       SUM(f.freight_value) AS freight_revenue
FROM fact_orders f
JOIN dim_products p ON p.product_key = f.product_key
GROUP BY p.product_id, p.category;

CREATE OR REPLACE VIEW delivery_sla_summary AS
WITH order_level_sla AS (
    SELECT DISTINCT
        f.order_id,
        c.state,
        f.delivery_days,
        f.is_late_delivery,
        EXTRACT(EPOCH FROM (f.order_delivered_customer_date - f.order_estimated_delivery_date)) / 86400.0 AS delay_vs_estimate_days
    FROM fact_orders f
    JOIN dim_customers c ON c.customer_key = f.customer_key
)
SELECT state,
       COUNT(*) AS total_orders,
       COUNT(*) FILTER (WHERE is_late_delivery IS NOT NULL) AS orders_with_sla,
       COUNT(*) FILTER (WHERE is_late_delivery IS TRUE) AS late_orders,
       ROUND(
           100.0 * COUNT(*) FILTER (WHERE is_late_delivery IS TRUE)
           / NULLIF(COUNT(*) FILTER (WHERE is_late_delivery IS NOT NULL), 0),
           2
       ) AS late_delivery_rate_pct,
       ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
       ROUND(AVG(delay_vs_estimate_days)::numeric, 2) AS avg_delay_vs_estimate_days
FROM order_level_sla
GROUP BY state;

CREATE OR REPLACE VIEW payment_method_summary AS
SELECT payment_type,
       COUNT(*) AS transactions,
       COUNT(DISTINCT order_id) AS orders,
       SUM(payment_amount) AS total_payment_amount,
       ROUND(AVG(payment_amount), 2) AS avg_payment_amount,
       ROUND(AVG(payment_installments), 2) AS avg_installments
FROM fact_payments
GROUP BY payment_type;
