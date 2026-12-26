-- Warehouse bootstrap DDL for PostgreSQL 16.
-- Defines layer schemas, partition-keyed raw landing tables, and the DQ audit log.
-- Dimensional models (staging, intermediate, snapshots, marts) are managed by dbt.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS marts;

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id TEXT NOT NULL,
    customer_unique_id TEXT NOT NULL,
    customer_zip_code_prefix TEXT,
    customer_city TEXT NOT NULL,
    customer_state CHAR(2) NOT NULL,
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (customer_id, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_customers_batch_date
    ON raw.customers (batch_date);
CREATE INDEX IF NOT EXISTS idx_raw_customers_unique_id
    ON raw.customers (customer_unique_id);

CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id TEXT NOT NULL,
    seller_zip_code_prefix TEXT,
    seller_city TEXT NOT NULL,
    seller_state CHAR(2) NOT NULL,
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (seller_id, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_sellers_batch_date
    ON raw.sellers (batch_date);

CREATE TABLE IF NOT EXISTS raw.category_translations (
    product_category_name TEXT NOT NULL,
    product_category_name_english TEXT NOT NULL,
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (product_category_name, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_category_translations_batch_date
    ON raw.category_translations (batch_date);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id TEXT NOT NULL,
    product_category_name TEXT,
    product_name_length INTEGER CHECK (product_name_length IS NULL OR product_name_length >= 0),
    product_description_length INTEGER CHECK (
        product_description_length IS NULL OR product_description_length >= 0
    ),
    product_photos_qty INTEGER CHECK (product_photos_qty IS NULL OR product_photos_qty >= 0),
    product_weight_g INTEGER CHECK (product_weight_g IS NULL OR product_weight_g >= 0),
    product_length_cm INTEGER CHECK (product_length_cm IS NULL OR product_length_cm >= 0),
    product_height_cm INTEGER CHECK (product_height_cm IS NULL OR product_height_cm >= 0),
    product_width_cm INTEGER CHECK (product_width_cm IS NULL OR product_width_cm >= 0),
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (product_id, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_products_batch_date
    ON raw.products (batch_date);

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    order_status TEXT NOT NULL CHECK (
        order_status IN (
            'created',
            'approved',
            'invoiced',
            'processing',
            'shipped',
            'delivered',
            'canceled',
            'unavailable'
        )
    ),
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, batch_date),
    CONSTRAINT chk_raw_orders_lifecycle CHECK (
        (order_approved_at IS NULL OR order_purchase_timestamp <= order_approved_at)
        AND (
            order_delivered_carrier_date IS NULL
            OR order_purchase_timestamp <= order_delivered_carrier_date
        )
        AND (
            order_delivered_customer_date IS NULL
            OR order_delivered_carrier_date IS NULL
            OR order_delivered_carrier_date <= order_delivered_customer_date
        )
        AND (
            order_delivered_customer_date IS NULL
            OR order_purchase_timestamp <= order_delivered_customer_date
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_raw_orders_batch_date
    ON raw.orders (batch_date);
CREATE INDEX IF NOT EXISTS idx_raw_orders_customer_id
    ON raw.orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_raw_orders_purchase_ts
    ON raw.orders (order_purchase_timestamp);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL CHECK (order_item_id > 0),
    product_id TEXT NOT NULL,
    seller_id TEXT NOT NULL,
    shipping_limit_date TIMESTAMP,
    price NUMERIC(18, 2) NOT NULL CHECK (price >= 0),
    freight_value NUMERIC(18, 2) NOT NULL CHECK (freight_value >= 0),
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, order_item_id, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_order_items_batch_date
    ON raw.order_items (batch_date);
CREATE INDEX IF NOT EXISTS idx_raw_order_items_product_id
    ON raw.order_items (product_id);
CREATE INDEX IF NOT EXISTS idx_raw_order_items_seller_id
    ON raw.order_items (seller_id);

CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id TEXT NOT NULL,
    payment_sequential INTEGER NOT NULL CHECK (payment_sequential > 0),
    payment_type TEXT NOT NULL,
    payment_installments INTEGER NOT NULL CHECK (payment_installments >= 0),
    payment_value NUMERIC(18, 2) NOT NULL CHECK (payment_value >= 0),
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, payment_sequential, batch_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_order_payments_batch_date
    ON raw.order_payments (batch_date);

CREATE TABLE IF NOT EXISTS audit.dq_audit_log (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_date DATE NOT NULL,
    load_batch_id TEXT NOT NULL,
    source_table TEXT NOT NULL,
    check_name TEXT NOT NULL,
    check_status TEXT NOT NULL CHECK (check_status IN ('pass', 'fail', 'warn')),
    records_checked INTEGER NOT NULL CHECK (records_checked >= 0),
    records_failed INTEGER NOT NULL CHECK (records_failed >= 0),
    quarantined_rows INTEGER NOT NULL DEFAULT 0 CHECK (quarantined_rows >= 0),
    error_message TEXT,
    check_metadata JSONB,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_dq_audit_log_batch_check_table UNIQUE (batch_date, check_name, source_table)
);

CREATE INDEX IF NOT EXISTS idx_dq_audit_log_batch_date
    ON audit.dq_audit_log (batch_date);
CREATE INDEX IF NOT EXISTS idx_dq_audit_log_status
    ON audit.dq_audit_log (check_status);
