-- Intermediate SQL Analytics: Window Functions, CTEs, Self-Joins, and Delivery SLA
-- Demonstrates production data engineering SQL patterns on the Olist Star Schema.

-- ====================
-- 1. RUNNING TOTAL & RANK: Monthly sales with cumulative revenue and month-over-month rank
-- ====================
WITH monthly_totals AS (
    SELECT
        d.year,
        d.month,
        SUM(f.total_amount) AS monthly_revenue,
        COUNT(DISTINCT f.order_id) AS monthly_orders
    FROM fact_orders f
    JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY d.year, d.month
)
SELECT
    year,
    month,
    monthly_revenue,
    monthly_orders,
    SUM(monthly_revenue) OVER (ORDER BY year, month) AS cumulative_revenue,
    RANK() OVER (ORDER BY monthly_revenue DESC) AS revenue_rank
FROM monthly_totals
ORDER BY year, month;


-- ====================
-- 2. LEAD/LAG: Month-over-month growth rate
-- ====================
WITH monthly_revenue AS (
    SELECT
        d.year * 100 + d.month AS year_month,
        SUM(f.total_amount) AS revenue
    FROM fact_orders f
    JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY d.year, d.month
)
SELECT
    year_month,
    revenue,
    LAG(revenue) OVER (ORDER BY year_month) AS prev_month_revenue,
    ROUND(
        100.0 * (revenue - LAG(revenue) OVER (ORDER BY year_month)) /
        NULLIF(LAG(revenue) OVER (ORDER BY year_month), 0),
        2
    ) AS growth_rate_pct
FROM monthly_revenue
ORDER BY year_month;


-- ====================
-- 3. NTILE: Customer value quartiles (RFM-style segmentation)
-- ====================
WITH customer_lifetime AS (
    SELECT
        c.customer_unique_id,
        COUNT(DISTINCT f.order_id) AS total_orders,
        SUM(f.total_amount) AS lifetime_value,
        MAX(d.full_date) AS last_order_date
    FROM fact_orders f
    JOIN dim_customers c ON c.customer_key = f.customer_key
    JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY c.customer_unique_id
)
SELECT
    customer_unique_id,
    total_orders,
    lifetime_value,
    last_order_date,
    NTILE(4) OVER (ORDER BY lifetime_value DESC) AS value_quartile
FROM customer_lifetime
ORDER BY lifetime_value DESC
LIMIT 20;


-- ====================
-- 4. SELF-JOIN: Repeat purchasers (customers who ordered the same product category across multiple orders)
-- ====================
-- IMPORTANT: In Olist, customer_key (customer_id) is 1:1 with order_id.
-- Repeat customer identity MUST be resolved via dim_customers.customer_unique_id.
WITH customer_category_orders AS (
    SELECT DISTINCT
        c.customer_unique_id,
        p.category,
        f.order_id,
        f.date_key
    FROM fact_orders f
    JOIN dim_customers c ON c.customer_key = f.customer_key
    JOIN dim_products p ON p.product_key = f.product_key
),
repeat_pairs AS (
    SELECT
        a.customer_unique_id,
        a.category,
        a.order_id AS first_order_id,
        b.order_id AS repeat_order_id
    FROM customer_category_orders a
    JOIN customer_category_orders b
        ON a.customer_unique_id = b.customer_unique_id
        AND a.category = b.category
        AND a.order_id < b.order_id
)
SELECT
    cco.customer_unique_id,
    cco.category,
    COUNT(DISTINCT cco.order_id) AS times_purchased
FROM customer_category_orders cco
WHERE EXISTS (
    SELECT 1
    FROM repeat_pairs rp
    WHERE rp.customer_unique_id = cco.customer_unique_id
      AND rp.category = cco.category
)
GROUP BY cco.customer_unique_id, cco.category
ORDER BY times_purchased DESC, cco.customer_unique_id
LIMIT 15;


-- ====================
-- 5. COMPLEX CTE: Product affinity (frequently co-purchased categories in multi-item baskets)
-- ====================
WITH order_categories AS (
    SELECT DISTINCT
        f.order_id,
        p.category
    FROM fact_orders f
    JOIN dim_products p ON p.product_key = f.product_key
),
category_pairs AS (
    SELECT
        a.category AS category_a,
        b.category AS category_b,
        COUNT(DISTINCT a.order_id) AS co_purchase_count
    FROM order_categories a
    JOIN order_categories b
        ON a.order_id = b.order_id
        AND a.category < b.category
    GROUP BY a.category, b.category
)
SELECT
    category_a,
    category_b,
    co_purchase_count,
    RANK() OVER (ORDER BY co_purchase_count DESC) AS affinity_rank
FROM category_pairs
WHERE co_purchase_count >= 5
ORDER BY co_purchase_count DESC
LIMIT 10;


-- ====================
-- 6. WINDOW + FILTER: Top 3 products per category by revenue
-- ====================
WITH product_revenue AS (
    SELECT
        p.category,
        p.product_id,
        SUM(f.total_amount) AS total_revenue,
        SUM(f.quantity) AS units_sold,
        ROW_NUMBER() OVER (PARTITION BY p.category ORDER BY SUM(f.total_amount) DESC) AS category_rank
    FROM fact_orders f
    JOIN dim_products p ON p.product_key = f.product_key
    GROUP BY p.category, p.product_id
)
SELECT
    category,
    product_id,
    total_revenue,
    units_sold,
    category_rank
FROM product_revenue
WHERE category_rank <= 3
ORDER BY category, category_rank;


-- ====================
-- 7. DELIVERY SLA: Late delivery rate and freight-to-price ratio by state
-- ====================
SELECT
    c.state,
    COUNT(DISTINCT f.order_id) AS orders,
    ROUND(AVG(f.delivery_days), 2) AS avg_delivery_days,
    ROUND(
        100.0 * COUNT(DISTINCT f.order_id) FILTER (WHERE f.is_late_delivery IS TRUE)
        / NULLIF(COUNT(DISTINCT f.order_id) FILTER (WHERE f.is_late_delivery IS NOT NULL), 0),
        2
    ) AS late_delivery_rate_pct,
    ROUND(100.0 * SUM(f.freight_value) / NULLIF(SUM(f.total_amount), 0), 2) AS freight_to_item_pct
FROM fact_orders f
JOIN dim_customers c ON c.customer_key = f.customer_key
GROUP BY c.state
HAVING COUNT(DISTINCT f.order_id) >= 50
ORDER BY late_delivery_rate_pct DESC;
