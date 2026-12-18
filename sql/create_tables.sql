-- Star Schema DDL for Olist E-Commerce Data Warehouse (PostgreSQL 16)
-- Includes lineage columns (load_batch_id, loaded_at), freight, seller_id,
-- payment_installments, delivery SLA timestamps, and composite/secondary indexes.

CREATE TABLE IF NOT EXISTS dim_customers (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id TEXT NOT NULL UNIQUE,
    customer_unique_id TEXT NOT NULL,
    city TEXT NOT NULL,
    state CHAR(2) NOT NULL,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dim_customers_unique_id ON dim_customers (customer_unique_id);
CREATE INDEX IF NOT EXISTS idx_dim_customers_state ON dim_customers (state);

CREATE TABLE IF NOT EXISTS dim_products (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dim_products_category ON dim_products (category);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    customer_key BIGINT NOT NULL REFERENCES dim_customers(customer_key),
    product_key BIGINT NOT NULL REFERENCES dim_products(product_key),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    seller_id TEXT,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    freight_value NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (freight_value >= 0),
    total_amount NUMERIC(14, 2) NOT NULL CHECK (total_amount >= 0),
    order_purchase_timestamp TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    delivery_days NUMERIC(8, 2),
    is_late_delivery BOOLEAN,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_date_product ON fact_orders (date_key, product_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON fact_orders (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_product ON fact_orders (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_seller ON fact_orders (seller_id);
CREATE INDEX IF NOT EXISTS idx_fact_orders_late ON fact_orders (is_late_delivery)
    WHERE is_late_delivery IS NOT NULL;

CREATE TABLE IF NOT EXISTS fact_payments (
    order_id TEXT NOT NULL,
    payment_sequential INTEGER NOT NULL,
    customer_key BIGINT NOT NULL REFERENCES dim_customers(customer_key),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    payment_type TEXT NOT NULL,
    payment_installments INTEGER NOT NULL DEFAULT 1 CHECK (payment_installments >= 0),
    payment_amount NUMERIC(14, 2) NOT NULL CHECK (payment_amount >= 0),
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE INDEX IF NOT EXISTS idx_fact_payments_customer ON fact_payments (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_payments_date ON fact_payments (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_payments_type ON fact_payments (payment_type);

CREATE TABLE IF NOT EXISTS quality_checks (
    check_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    load_batch_id TEXT,
    check_name TEXT NOT NULL,
    check_status TEXT NOT NULL CHECK (check_status IN ('pass', 'fail', 'warn')),
    records_checked INTEGER NOT NULL CHECK (records_checked >= 0),
    records_failed INTEGER NOT NULL CHECK (records_failed >= 0),
    error_message TEXT,
    check_metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_quality_checks_timestamp ON quality_checks (run_timestamp);
CREATE INDEX IF NOT EXISTS idx_quality_checks_name ON quality_checks (check_name);
CREATE INDEX IF NOT EXISTS idx_quality_checks_batch ON quality_checks (load_batch_id);
