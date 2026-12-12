# E-Commerce Data Pipeline (Olist Star Schema ETL)

A batch ETL pipeline that extracts 6 relational Olist e-commerce CSV tables, enforces schema and referential-integrity validation gates, and loads a PostgreSQL star schema with idempotent `ON CONFLICT DO NOTHING` inserts, analytical views, and quality-trend logging.

## Problem Statement

Multi-table e-commerce exports routinely contain duplicate keys, orphaned line items, inconsistent payment-to-item totals, and mixed order statuses. Loading raw extracts directly into analytics tables breaks downstream BI queries and creates non-idempotent re-runs. This pipeline validates keys, foreign-key references, arithmetic consistency, and value bounds before writing atomically into a normalized dimensional warehouse.

## Architecture

```mermaid
flowchart LR
    A[Raw CSVs<br/>scripts/fetch_data.py or Kaggle Olist] --> B[Extract<br/>src/extract.py]
    B --> C[Transform<br/>src/transform.py]
    C --> D[Validate<br/>src/validate.py]
    D --> E[Load Star Schema<br/>src/load.py -> PostgreSQL]
    E --> F[SQL Views & Queries<br/>sql/views.sql + analytics]
```

- **Star Schema (`sql/create_tables.sql`):** `dim_customers`, `dim_products`, `dim_date`, `fact_orders`, `fact_payments`, plus optional quality-monitor audit logging (`src/quality_monitor.py`).
- **Idempotency:** All dimension and fact loads execute in a single transaction with `INSERT ... ON CONFLICT DO NOTHING`, making re-runs and backfills safe.
- **Reproducible Data Acquisition (`scripts/fetch_data.py`):** Generates a full 100,000-order, 6-table Olist-schema CSV dataset on demand (no Kaggle credentials required) into `data/raw/` (gitignored).

## Dataset Source & Scale

- **Source:** Supports either the real Kaggle Olist Brazilian E-Commerce CSV export OR a realistic **synthetic** Olist-schema 6-table dataset generated deterministically via `scripts/fetch_data.py` (no Kaggle credentials required).
- **Schema:** 6 Olist relational CSVs (`customers`, `products`, `orders`, `order_items`, `order_payments`, `category_translations`).
- **Scale:** Verified locally on **100,000 synthetic orders / 405,010 total raw rows** generated via `scripts/fetch_data.py` (drop-in compatible with the real Kaggle Olist export).

## Tech Stack

- **Language & ETL:** Python 3.11+, pandas, NumPy, psycopg 3
- **Warehouse & Infra:** PostgreSQL 16, Docker Compose, SQL (CTEs, window functions, star schema)
- **Quality & CI:** pytest, pytest-cov, Ruff, GitHub Actions

## Quickstart

```bash
# 1. Install dependencies
make install

# 2. Generate 100,000-order Olist-schema raw CSVs into data/raw/
make fetch

# 3. Start PostgreSQL via Docker Compose and configure .env
cp .env.example .env
make up

# 4. Run full ETL pipeline
PYTHONPATH=src .venv/bin/python src/pipeline.py

# 5. Run unit test suite and linter
make test
make lint
```

## Verified Results

- **100k-Order End-to-End Extract -> Transform -> Validate:** Verified cleanly across `100,000` raw orders (`95,057` delivered orders, `100,000` customers, `5,000` products, `1,095` calendar dates) with zero validation failures.
- **Automated Tests:** `pytest -v tests/test_pipeline.py tests/test_load_unit.py` — **24 passed (39 subtests)** with `100%` coverage on `extract.py` and `transform.py`, `96%` on `validate.py`, and `90%` on `load.py`.
- **Linter:** `ruff check src scripts tests` — **0 errors**.
