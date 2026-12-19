# E-Commerce Data Pipeline & PostgreSQL 16 Star-Schema Warehouse

[![CI](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791.svg)](https://www.postgresql.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A production-grade batch ETL pipeline and dimensional data warehouse for the **Olist Brazilian E-Commerce** dataset (plus a 250k-order scaled synthetic generator). Built with **Python 3.12**, **PostgreSQL 16**, **native `COPY` + `TEMP` staging upserts**, **single-pass data validation**, **Parquet quarantine sinks**, and **Delivery SLA & merchandising analytics**.

![Architecture Overview](docs/images/architecture.png)

---

## Key Engineering Capabilities

- **High-Throughput PostgreSQL `COPY` Loader (`src/ecommerce_pipeline/load.py`):** Streams DataFrames in 50k-row CSV chunks via `COPY ... FROM STDIN` into `TEMP ... ON COMMIT DROP` staging tables, followed by set-based `INSERT ... ON CONFLICT DO UPDATE` (SCD Type 1 on dimensions, idempotent upsert on facts) with `load_batch_id` and `loaded_at` lineage columns. Retains `--load-method executemany` for apples-to-apples benchmarking.
- **Single-Pass Validation & Quarantine Sink (`transform.py`, `validate.py`, `quality_monitor.py`):** Runs 21 schema, referential-integrity, range, and arithmetic rules **once** to produce a `ValidationReport` persisted directly to `quality_checks`. Rejected/dirty rows are exported to `data/quarantine/rejected_rows.parquet` with explicit `source_table` and `rejection_reason` columns.
- **Delivery SLA & Logistics Modeling (`sql/create_tables.sql`, `sql/views.sql`):** Preserves `freight_value`, `seller_id`, `payment_installments`, and delivery timestamps (`order_purchase_timestamp`, `order_delivered_customer_date`, `order_estimated_delivery_date`), deriving `delivery_days` and `is_late_delivery` across 5 analytical views.
- **Dual Data Acquisition (`scripts/fetch_data.py`):** Downloads the **real Olist dataset** directly from HuggingFace (`bulutttt/olist-raw-data`, zero credentials required) or generates a **250,000+ order synthetic dataset** with ~20% multi-item baskets, ~8% split payments, repeat `customer_unique_id`s, delivery SLA variance, and optional `--dirty-rate` fault injection.

---

## Star Schema & Indexing Model

```mermaid
erDiagram
    dim_customers ||--o{ fact_orders : "customer_key"
    dim_products  ||--o{ fact_orders : "product_key"
    dim_date      ||--o{ fact_orders : "date_key"
    dim_customers ||--o{ fact_payments : "customer_key"
    dim_date      ||--o{ fact_payments : "date_key"

    dim_customers {
        bigint customer_key PK
        text customer_id UK
        text customer_unique_id "IDX"
        text city
        char state "IDX"
        text load_batch_id
        timestamptz loaded_at
    }
    dim_products {
        bigint product_key PK
        text product_id UK
        text category "IDX"
        text load_batch_id
        timestamptz loaded_at
    }
    dim_date {
        int date_key PK
        date full_date UK
        int year
        int month
        int day
    }
    fact_orders {
        text order_id PK
        int order_item_id PK
        bigint customer_key FK
        bigint product_key FK
        int date_key FK
        text seller_id "IDX"
        numeric unit_price
        numeric freight_value
        numeric total_amount
        numeric delivery_days
        boolean is_late_delivery "Partial IDX"
        text load_batch_id
    }
    fact_payments {
        text order_id PK
        int payment_sequential PK
        bigint customer_key FK
        int date_key FK
        text payment_type "IDX"
        int payment_installments
        numeric payment_amount
        text load_batch_id
    }
```

---

## Real PostgreSQL 16.16 Performance Benchmarks

All numbers below were measured live against Docker `postgres:16-alpine` (PostgreSQL 16.16) and committed in [`reports/benchmark_results.json`](reports/benchmark_results.json).

![PostgreSQL 16 Benchmarks](docs/images/copy_vs_executemany_benchmark.png)

### 1. Bulk Load Throughput (`COPY` + Staging Upsert vs `executemany`)

| Dataset | Warehouse Rows Loaded | `COPY` Staging Upsert | `executemany` (psycopg3) | Throughput (`COPY`) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Real Olist** (`bulutttt/olist-raw-data`) | 343,957 | **9.97s** | 13.02s | **34,491 rows/s** | **1.31x** |
| **Scaled Synthetic** (`250,000` orders) | 826,651 | **24.79s** | 32.38s | **33,351 rows/s** | **1.31x** |

*Note: `psycopg` 3's `executemany` uses implicit pipeline batching, making it a strong baseline. `COPY` into `TEMP` staging tables + set-based `ON CONFLICT DO UPDATE` still sustains ~33–34.5k rows/sec end-to-end across all 5 star-schema tables with full transactional atomicity and lineage stamping.*

### 2. Query Optimization: `EXPLAIN (ANALYZE, BUFFERS)` on 250k-Order Warehouse (826,651 rows)

Median of 3 runs after `ANALYZE`, comparing primary-key-only tables vs composite & secondary indexes:

| Analytical Query | Target Index | Before (ms) | After (ms) | Speedup | Plan Change |
| --- | --- | ---: | ---: | ---: | --- |
| `repeat_customer_history_lookup` | `idx_dim_customers_unique_id` + `idx_fact_orders_customer` | 24.08 | **0.045** | **535.1x** | Seq Scan → Bitmap + Index Scan |
| `seller_performance_lookup` | `idx_fact_orders_seller` | 14.63 | **0.624** | **23.4x** | Seq Scan → Bitmap Index Scan |
| `monthly_payments_range` | `idx_fact_payments_date` | 10.34 | **4.609** | **2.24x** | Seq Scan → Bitmap Index Scan |
| `monthly_window_category_revenue` | `idx_fact_orders_date_product` (composite) | 18.32 | **12.228** | **1.50x** | Seq Scan → Bitmap Index Scan |
| `late_delivery_sla_filter` (~8% rows) | `idx_fact_orders_late` (partial) | 28.74 | 30.63 | 0.94x | Planner keeps Seq Scan at ~8% selectivity |
| `voucher_payments_by_state` (~12% rows) | `idx_fact_payments_type` | 29.86 | 33.76 | 0.88x | Bitmap Heap Scan overhead on 12% scatter |

---

## Real Olist Analytics Results

Verified on the real Olist Brazilian E-Commerce dataset (`99,441` raw orders → `96,478` delivered orders, `110,197` order items, `100,756` payments, `99,441` customers, `32,951` products, `612` calendar dates):

| KPI | Measured Value |
| --- | ---: |
| Delivered Orders (`fact_orders`) | **96,478** |
| Order Items Sold | **110,197** |
| Item Revenue (excl. freight) | **BRL 13,221,498.11** |
| Freight Revenue | **BRL 2,198,275.64** |
| Gross Merchandise Value (GMV) | **BRL 15,419,773.75** |
| Average Order Value (Item) | **BRL 137.04** |
| Average Delivery Time | **12.47 days** |
| Overall Late Delivery Rate | **8.11%** (SP: `5.89%` / `8.76d` vs MA: `19.67%` / `21.57d`) |
| Top Repeat Category Purchaser (Query #4) | `sports_leisure` (**10** repeat orders by one `customer_unique_id`) |
| Top Co-Purchased Categories (Query #5) | `bed_bath_table` + `furniture_decor` (**70** multi-item baskets) |

![Revenue and SLA Analytics](docs/images/revenue_and_sla_analytics.png)

![Category and Payment Behavior](docs/images/category_affinity_and_payments.png)

---

## Quickstart

```bash
# 1. Install package & dev dependencies into .venv
make install

# 2. Download REAL Olist CSVs from HuggingFace into data/raw/ (gitignored)
make fetch
# Or generate a 250,000-order scaled synthetic dataset:
# make fetch-synthetic

# 3. Configure credentials and start PostgreSQL 16 via Docker Compose
cp .env.example .env
make up

# 4. Run the full ETL pipeline (COPY staging upsert + Parquet quarantine + quality_checks)
make run
# Or invoke the installed CLI directly:
# .venv/bin/ecommerce-etl --load-method copy

# 5. Run unit tests (≥85% coverage gate) and Ruff linter
make test
make lint
```

### Run via Docker Compose (Full Stack)

```bash
cp .env.example .env
docker compose --profile etl up --build
```

---

## Verification & CI

- **Automated Test Suite:** **47 tests (50 subtests)** passing across extraction, transformation, SLA computation, Parquet quarantine sink, single-pass validation, quality monitoring, `COPY` + `executemany` loaders, and live PostgreSQL 16 integration tests — **98% line coverage** (`--cov-fail-under=85` enforced in GitHub Actions).
- **Static Analysis:** `ruff check .` — **0 errors**.
- **SQL Analytics Suite:** All queries in [`sql/analytics_queries.sql`](sql/analytics_queries.sql) and [`sql/intermediate_analytics.sql`](sql/intermediate_analytics.sql) (including repeat category purchasers via `customer_unique_id`, co-purchased category affinity, RFM quartiles, MoM growth, and state-level Delivery SLA) verified end-to-end against PostgreSQL 16.
