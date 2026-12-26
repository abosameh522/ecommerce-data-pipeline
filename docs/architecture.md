# Warehouse & Batch ELT Architecture

## 1. Overview

This repository implements a scheduled batch ELT pipeline and Kimball dimensional data warehouse for the Olist Brazilian E-Commerce dataset on PostgreSQL 16, scheduled with Apache Airflow and modeled with dbt.

Core design goals:

- **Idempotent date-partitioned ingestion:** Re-running any historical logical date (`ds`) replaces only that date's raw landing slice, quarantine file, and audit records without duplicating rows or overwriting newer state updates.
- **Full order lifecycle tracking:** Retain all order statuses (`created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `canceled`, `unavailable`) and reconcile late-arriving lifecycle updates incrementally.
- **Historical attribute tracking (SCD Type 2):** Preserve seller and customer geographic changes over time via dbt snapshots with deterministic business-date validity windows.
- **Exact monetary arithmetic:** Parse, validate, store, and reconcile all currency fields using Python `Decimal` and PostgreSQL `NUMERIC(18, 2)` with zero floating-point conversion.
- **Declarative warehouse partitioning:** Partition high-volume order fact tables monthly by `order_purchase_date` with composite B-tree and BRIN indexes verified via `EXPLAIN (ANALYZE, BUFFERS)`.
- **Bounded local and CI footprint:** Pin all container images and Python packages, bake all dependencies at build time, and enforce explicit `mem_limit` caps keeping steady-state memory comfortably under 6 GiB.

---

## 2. End-to-End Data Flow

```mermaid
flowchart LR
    Landing["Daily Landing Drops<br/>data/landing/ds=YYYY-MM-DD/<br/>(7 Olist CSVs)"]
    Validate["Pre-Load Validation<br/>Decimal, Schema, Timestamps,<br/>Cross-Batch FK, Reconciliation"]
    Quarantine["Parquet Quarantine<br/>data/quarantine/batch_date=ds/<br/>rejected_rows.parquet"]
    Audit["audit.dq_audit_log<br/>Upserted by (batch_date, check, table)"]
    Raw["raw.* Tables (PG 16)<br/>COPY + TEMP Staging<br/>Keyed by (natural_key, batch_date)"]
    Staging["dbt staging.* (Views)<br/>Typing, Renaming, Dedup"]
    Inter["dbt intermediate.*<br/>Latest Lifecycle + Effective Dates"]
    Snaps["dbt snapshots.* (SCD2)<br/>snap_customers, snap_sellers"]
    Marts["dbt marts.* (Kimball Star)<br/>Dims + Monthly Partitioned Facts"]
    Tests["dbt test + Freshness +<br/>Partition Pruning Check"]

    Landing --> Validate
    Validate -->|Invalid Rows| Quarantine
    Validate -->|Metrics & Counts| Audit
    Validate -->|Clean Partition| Raw
    Raw --> Staging
    Staging --> Inter
    Inter --> Snaps
    Inter --> Marts
    Snaps --> Marts
    Marts --> Tests
    Tests -->|Partition Stats| Audit
```

---

## 3. PostgreSQL Schema Layout & Kimball Star Schema

All analytical objects live inside the `ecommerce_warehouse` database, isolated from Airflow's metadata database (`airflow_meta`), separated across six PostgreSQL schemas:

| Schema | Owner | Materialization | Responsibility |
| --- | --- | --- | --- |
| `raw` | Python loader (`psycopg` `COPY`) | Partition-keyed heap tables | Immutable-per-`batch_date` landing slices for all 7 source CSVs (`batch_date`, `load_batch_id`, `ingested_at`). |
| `audit` | Python loader & DAG checks | Regular table | `audit.dq_audit_log` storing check outcomes, quarantine counts, and partition metrics keyed by `(batch_date, check_name, source_table)`. |
| `staging` | dbt | Views | Light cleansing, column renaming, `NUMERIC(18, 2)` casting, and deterministic deduplication per `(natural_key, batch_date)`. |
| `intermediate` | dbt | Views | Order lifecycle resolution (`int_orders_enriched`) and change-date calculation (`int_customers_current`, `int_sellers_current`). |
| `snapshots` | dbt | Snapshot tables | SCD Type 2 history (`snap_customers`, `snap_sellers`). |
| `marts` | dbt | Tables, partitioned incremental tables, reporting views | Kimball Star Schema (`dim_*`, `fct_*`) and BI-ready reporting marts (`mart_*`). |

### Dimensional Model

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_sk"
    dim_date ||--o{ fct_orders : "purchase_date_key"
    dim_customers ||--o{ fct_order_items : "customer_sk"
    dim_sellers ||--o{ fct_order_items : "seller_sk"
    dim_products ||--o{ fct_order_items : "product_sk"
    dim_date ||--o{ fct_order_items : "purchase_date_key"
    dim_customers ||--o{ fct_payments : "customer_sk"
    dim_date ||--o{ fct_payments : "purchase_date_key"

    dim_customers {
        text customer_sk PK
        text customer_id
        text customer_unique_id
        text customer_zip_code_prefix
        text customer_city
        char customer_state
        timestamptz valid_from
        timestamptz valid_to
        boolean is_current
    }
    dim_sellers {
        text seller_sk PK
        text seller_id
        text seller_zip_code_prefix
        text seller_city
        char seller_state
        timestamptz valid_from
        timestamptz valid_to
        boolean is_current
    }
    dim_products {
        text product_sk PK
        text product_id UK
        text category_pt
        text category_en
        int product_name_length
        int product_description_length
        int product_weight_g
        int product_length_cm
        int product_height_cm
        int product_width_cm
        int product_photos_qty
        date last_batch_date
    }
    dim_date {
        int date_key PK
        date full_date UK
        int year
        int quarter
        int month
        text month_name
        int week_of_year
        int day_of_month
        int day_of_week
        boolean is_weekend
    }
    fct_orders {
        text order_id PK
        date order_purchase_date PK
        text customer_sk FK
        text customer_id
        int purchase_date_key FK
        text order_status
        timestamp order_purchase_timestamp
        timestamp order_approved_at
        timestamp order_delivered_carrier_date
        timestamp order_delivered_customer_date
        timestamp order_estimated_delivery_date
        numeric approval_hours
        numeric delivery_days
        numeric delay_vs_estimate_days
        boolean is_delivered
        boolean is_canceled
        boolean is_late_delivery
        int item_count
        numeric item_subtotal
        numeric freight_total
        numeric gross_order_value
        numeric total_payment_value
        numeric payment_variance
        date first_batch_date
        date last_batch_date
        text load_batch_id
    }
    fct_order_items {
        text order_id PK
        int order_item_id PK
        date order_purchase_date PK
        text customer_sk FK
        text seller_sk FK
        text product_sk FK
        int purchase_date_key FK
        int quantity
        numeric unit_price
        numeric freight_value
        numeric gross_item_value
        timestamp shipping_limit_date
        text order_status
        boolean is_late_delivery
        date first_batch_date
        date last_batch_date
        text load_batch_id
    }
    fct_payments {
        text payment_sk PK
        text order_id
        int payment_sequential
        text customer_sk FK
        int purchase_date_key FK
        date order_purchase_date
        text payment_type
        int payment_installments
        numeric payment_value
        text order_status
        date first_batch_date
        date last_batch_date
        text load_batch_id
    }
```

### Reporting Marts

Ad-hoc SQL views are replaced by tested dbt reporting models in `marts`:

- `mart_monthly_sales`: monthly order volume, delivered vs canceled orders, item revenue, freight revenue, gross merchandise value (GMV), month-over-month growth, average delivery time, and late delivery rate.
- `mart_delivery_sla_by_state`: state-level delivery SLA metrics joined via point-in-time `customer_sk`.
- `mart_seller_performance`: seller-level order count, items sold, GMV, freight-to-price ratio, and late delivery rate joined via point-in-time `seller_sk`.

---

## 4. Idempotency, Late-Arriving Updates & Backfill Semantics

A common failure mode in batch warehouses is **backfill regression**: re-running Day 1 (`2024-06-01`) after Day 2 (`2024-06-02`) has already landed overwrites newer order statuses or creates spurious SCD Type 2 versions. This architecture prevents both bugs structurally:

1. **Partition-keyed `raw.*` tables:** Every `raw` table includes `batch_date` in its primary key (for example, `PRIMARY KEY (order_id, batch_date)` on `raw.orders` and `PRIMARY KEY (seller_id, batch_date)` on `raw.sellers`). Loading `ds` executes inside a single PostgreSQL transaction:
   - `DELETE FROM raw.<table> WHERE batch_date = %(batch_date)s`
   - `COPY` cleaned CSV chunks into `CREATE TEMP TABLE ... ON COMMIT DROP`
   - `INSERT INTO raw.<table> ... SELECT ... FROM tmp`
   Re-running Day 1 replaces only Day 1's slice; Day 2's slice remains intact.
2. **Latest-state lifecycle resolution:** `intermediate.int_orders_enriched` computes each order's current state across all loaded `batch_date` slices by ranking `ORDER BY batch_date DESC`, preserving `MIN(batch_date) AS first_batch_date` and `MAX(batch_date) AS last_batch_date`. Re-running Day 1 cannot revert an order that transitioned `shipped -> delivered` on Day 2.
3. **Incremental lookback merge:** `fct_orders`, `fct_order_items`, and `fct_payments` filter incremental source records using a configurable lookback window on `last_batch_date` (default 3 days) around the active run's `batch_date`, merging by primary key (`DELETE + INSERT` inside one transaction) so late-arriving status transitions update existing rows without duplicating them.
4. **Deterministic SCD Type 2 snapshots:** `int_sellers_current` and `int_customers_current` inspect each entity's `raw` history ordered by `batch_date ASC`, detect genuine attribute changes via `LAG(...) IS DISTINCT FROM (...)`, and derive `attribute_effective_at` as the `batch_date` when the current attribute version first appeared. `snap_sellers` and `snap_customers` use dbt `strategy='timestamp'` on `attribute_effective_at`.
   - Unchanged entities on Day 2 keep their Day 1 `attribute_effective_at`, producing zero spurious versions.
   - Changed entities on Day 2 close version 1 (`valid_to = 2024-06-02 00:00:00+00`) and open version 2 (`valid_from = 2024-06-02 00:00:00+00`, `valid_to = NULL`).
   - Re-running Day 1 after Day 2 yields the identical `int_*_current` output, making `dbt snapshot` a clean no-op.
   - Facts join SCD2 dimensions deterministically on `(first_batch_date::timestamp at time zone 'UTC') >= d.valid_from AND ((first_batch_date::timestamp at time zone 'UTC') < d.valid_to OR d.valid_to IS NULL)`, preventing join fan-out and preserving historical attribution for both 2016–2018 Olist replays and multi-day backfills.
5. **Partitioned quarantine and idempotent audit log:** Rejected rows are written to `data/quarantine/batch_date=YYYY-MM-DD/rejected_rows.parquet` (atomic per `ds`), and `audit.dq_audit_log` upserts on `UNIQUE (batch_date, check_name, source_table)`.

---

## 5. Monetary Precision & Data Quality Contracts

### Exact Decimal Arithmetic

- Python ingestion (`src/ecommerce_pipeline/contracts.py`) parses `price`, `freight_value`, and `payment_value` directly from raw CSV strings into `decimal.Decimal` quantized to `0.01` (`ROUND_HALF_UP`). Values that are non-finite, negative, non-numeric, or `>= 10^16` are rejected before loading.
- Decimal strings are streamed via `COPY` into `NUMERIC(18, 2)` columns across `raw.*` and explicitly cast to `NUMERIC(18, 2)` across all dbt models.
- A dbt singular test (`assert_numeric_monetary_precision.sql`) inspects `information_schema.columns` across `raw`, `staging`, `intermediate`, and `marts` to guarantee zero `real` or `double precision` columns exist and every monetary column in `marts` is `NUMERIC(18, 2)`.

### Pre-Load Quarantine Contract

Invalid rows are isolated into `data/quarantine/batch_date=YYYY-MM-DD/rejected_rows.parquet` (`batch_date`, `source_table`, `rejection_reason`, `record_payload`) while valid rows in the same batch continue loading. Cross-batch foreign key checks evaluate against incoming batch keys unioned with existing `raw.*` keys from other dates so late-arriving order updates referencing earlier customers, sellers, or products pass cleanly.

| Source Table | Contract Rule | Rejection Reason Code |
| --- | --- | --- |
| `customers` | Valid 32-hex `customer_id`, `customer_unique_id`, 2-letter uppercase `customer_state` | `invalid_customer_id_or_state` |
| `sellers` | Valid 32-hex `seller_id`, 2-letter uppercase `seller_state` | `invalid_seller_id_or_state` |
| `categories` | Non-blank Portuguese and English category names | `missing_category_translation` |
| `products` | Valid 32-hex `product_id`; non-negative weight and dimensions when present | `invalid_product_fields` |
| `orders` | Valid 32-hex IDs, known `order_status`, parseable `order_purchase_timestamp` | `invalid_order_fields_or_timestamp` |
| `orders` | Non-inverted lifecycle order: `purchase <= approved`, `purchase <= carrier <= delivered` | `inverted_order_timestamps` |
| `orders` | `customer_id` exists in batch or prior `raw.customers` | `orphan_customer_id` |
| `order_items` | Valid IDs, positive `order_item_id`, valid non-negative `Decimal` `price` and `freight_value` | `invalid_item_fields_or_amount` |
| `order_items` | `order_id`, `product_id`, `seller_id` exist in batch or prior `raw.*` | `orphan_item_reference` |
| `order_payments` | Valid `order_id`, positive `payment_sequential`, non-negative `payment_installments`, non-blank `payment_type`, valid `Decimal` `payment_value` | `invalid_payment_fields_or_amount` |
| `order_payments` | `order_id` exists in batch or prior `raw.orders` | `orphan_payment_order_id` |
| `orders` + children | When both items and payments arrive in the batch for an order (and child PKs have no conflicting duplicates), `ABS(SUM(payment_value) - SUM(price + freight_value)) <= tolerance` (default `0.05` BRL; configurable to `0.00`); offending order + its items + payments are quarantined together | `payment_order_amount_mismatch` |

### dbt Warehouse Tests & Source Freshness

- **Source freshness:** `dbt source freshness` checks `raw.*` tables on `ingested_at` (`warn_after: 24h`, `error_after: 72h`).
- **Schema tests:** `not_null`, `unique`, `relationships`, and `accepted_values` on all keys and categorical columns (203 total data tests across staging, intermediate, snapshots, marts, and singular invariants).
- **Singular reconciliation & invariant tests (`dbt/tests/`):**
  - `assert_payment_order_reconciliation.sql`: verifies `0.00` variance between `fct_orders.total_payment_value` and `SUM(fct_payments.payment_value)` across all orders, and verifies `ABS(payment_variance) <= tolerance` for orders carrying both line items and payment records.
  - `assert_order_items_sum_matches_fct_orders.sql`: verifies `fct_order_items` gross totals match `fct_orders.gross_order_value` with `0.00` variance.
  - `assert_no_overlapping_scd2_windows.sql`: verifies non-overlapping `[valid_from, valid_to)` ranges and a single current record per natural key in `dim_customers` and `dim_sellers`.
  - `assert_numeric_monetary_precision.sql`: verifies `NUMERIC(18, 2)` across all monetary columns in `marts` and zero floating-point columns across warehouse schemas.
  - `assert_order_lifecycle_timestamps.sql`: verifies zero inverted lifecycle timestamps in `fct_orders`.
  - `assert_fact_partitions_attached.sql`: verifies `marts.fct_orders` and `marts.fct_order_items` are declarative partitioned parents (`relkind = 'p'`) with attached child partitions in `pg_catalog.pg_inherits`.

---

## 6. PostgreSQL 16 Partitioning & Indexing Strategy

Default `dbt-postgres` `incremental` materializations execute `CREATE TABLE ... AS SELECT`, which produces unpartitioned heap tables and wipes out manual partitioning on `--full-refresh`. To keep partitioning fully managed by dbt:

- A custom materialization (`dbt/macros/materializations/partitioned_incremental.sql`) paired with an `is_incremental()` override (`dbt/macros/is_incremental.sql`) manages `marts.fct_orders` and `marts.fct_order_items`:
  - **Initial build and `--full-refresh`:** Creates the declarative parent table with `PARTITION BY RANGE (order_purchase_date)` and a composite primary key including the partition column (`(order_id, order_purchase_date)` and `(order_id, order_item_id, order_purchase_date)`).
  - **Dynamic partition provisioning:** Before every load, `ensure_monthly_partitions` creates missing monthly child partitions (`<table_name>_yYYYYmMM FOR VALUES FROM ('YYYY-MM-01') TO ('<next_month>')`) for every distinct month in the incoming batch.
  - **Incremental merge:** Executes atomic `DELETE` + `INSERT` against the parent table; PostgreSQL routes rows automatically to the matching monthly child partitions.
- **Partitioned indexes** (declared on parent tables, automatically propagated by PostgreSQL 16 to every child partition):
  - `marts.fct_orders`: `BRIN (order_purchase_date) WITH (pages_per_range = 32)`, composite B-tree `(customer_sk, order_purchase_date)`, composite B-tree `(order_status, order_purchase_date)`.
  - `marts.fct_order_items`: `BRIN (order_purchase_date) WITH (pages_per_range = 32)`, composite B-tree `(seller_sk, order_purchase_date)`, composite B-tree `(product_sk, order_purchase_date)`.
  - `marts.fct_payments`: composite B-tree `(purchase_date_key, payment_type)` and `(order_id)`.
- **Automated verification:** `scripts/verify_warehouse_perf.py` compares `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plans between partitioned `marts.fct_orders` / `marts.fct_order_items` and temporary unpartitioned baseline tables with identical rows, programmatically asserting partition pruning (`1 of N` child partitions scanned), index usage, and reduced shared buffer reads.

---

## 7. Scheduling & Runtime Architecture

### Apache Airflow Setup

- Base image: `apache/airflow:slim-2.10.5-python3.12` (lean Debian base without unused cloud providers).
- Execution mode: `LocalExecutor` backed by a dedicated `postgres-airflow` database. Avoiding Celery/Redis eliminates broker overhead and keeps memory predictable on local laptops and CI runners.
- Dependency isolation: `docker/Dockerfile.airflow` bakes `ecommerce_pipeline` and `psycopg2-binary` into Airflow's Python environment using Airflow 2.10.5's constraints file, and installs `dbt-core` + `dbt-postgres` into a separate virtualenv at `/opt/dbt-venv`. Zero packages are installed at container startup or task runtime.

### DAG Design

1. **`olist_daily_elt`** (`dags/olist_daily_elt.py`, `schedule="@daily"`, `catchup=False`, `max_active_runs=1`):
   - Policies: `retries=2`, `retry_delay=timedelta(minutes=2)`, `retry_exponential_backoff=True`, `max_retry_delay=timedelta(minutes=15)`, `execution_timeout=timedelta(minutes=20)`, `sla=timedelta(minutes=30)`, structured failure and SLA-miss callbacks.
   - Task chain (8 tasks):
     1. `verify_landing_partition` — validates landing directory `ds={{ ds }}` exists and contains all 7 required CSVs (skips cleanly via `AirflowSkipException` if `PIPELINE_ALLOW_EMPTY_LANDING=true`, fails explicitly on partial drops).
     2. `validate_and_stage_raw` — runs `ecommerce-ingest` pre-load contracts, writes partitioned Parquet quarantine, `COPY`-loads `raw.*` for `batch_date={{ ds }}`, and upserts `audit.dq_audit_log`.
     3. `dbt_source_freshness` — runs `/opt/dbt-venv/bin/dbt source freshness`.
     4. `dbt_run_staging_intermediate` — runs `/opt/dbt-venv/bin/dbt run --select staging intermediate --vars '{"batch_date": "{{ ds }}"}'`.
     5. `dbt_snapshot` — runs `/opt/dbt-venv/bin/dbt snapshot`.
     6. `dbt_run_marts` — runs `/opt/dbt-venv/bin/dbt run --select marts --vars '{"batch_date": "{{ ds }}"}'`.
     7. `dbt_test_warehouse` — runs `/opt/dbt-venv/bin/dbt test` with `batch_date` and `payment_reconciliation_tolerance`.
     8. `verify_partition_health` — verifies `relkind = 'p'`, attached monthly partitions, and payment reconciliation variance, upserting results into `audit.dq_audit_log`.
2. **`warehouse_maintenance`** (`dags/warehouse_maintenance.py`, `schedule="@weekly"`, `catchup=False`, `max_active_runs=1`):
   - Task chain (3 tasks):
     1. `ensure_upcoming_partitions` — pre-creates monthly child partitions for the active month and 2 months ahead on `fct_orders` and `fct_order_items`.
     2. `analyze_partitioned_facts` — runs `ANALYZE` across `fct_orders`, `fct_order_items`, and `fct_payments`.
     3. `audit_partition_health` — records attached partition counts, live tuple estimates, and `last_analyze` timestamps in `audit.dq_audit_log`.

---

## 8. Pinned Versions & Container Resource Budget

### Pinned Software Versions

| Component | Pinned Version | Isolation / Notes |
| --- | --- | --- |
| Python | `3.12` | Matches container runtime and GitHub Actions |
| PostgreSQL | `postgres:16.16-alpine` | Dedicated `postgres-warehouse` and `postgres-airflow` containers |
| Apache Airflow | `apache/airflow:slim-2.10.5-python3.12` | `LocalExecutor`, tuned worker/parser limits |
| `dbt-core` / `dbt-postgres` | `1.10.23` / `1.10.2` | Isolated `/opt/dbt-venv` inside Airflow image |
| `psycopg[binary]` | `3.2.13` | `COPY FROM STDIN` warehouse loader |
| `psycopg2-binary` | `2.9.10` | Airflow metadata DB and dbt-postgres driver |
| `pandas` / `numpy` / `pyarrow` | `2.1.4` / `1.26.4` / `19.0.0` | Aligned with Airflow 2.10.5 Python 3.12 constraints |
| `python-dotenv` | `1.0.1` | Local `.env` loading |
| `ruff` | `>=0.8.4,<1.0` | Python lint and formatting |
| `sqlfluff` / `sqlfluff-templater-dbt` | `4.6.1` / `4.6.1` | PostgreSQL + dbt SQL linting |
| `pytest` / `pytest-cov` | `8.3.4` (container) / `>=8.3,<9` (dev) | Unit, DAG (`TestAirflowDagBag`), and integration test suites |

### Container Memory Budget (`docker-compose.yml`)

| Service | Image | Hard `mem_limit` | Measured Post-Olist RSS | Tuning Highlights |
| --- | --- | ---: | ---: | --- |
| `postgres-warehouse` | `postgres:16.16-alpine` | `1536m` | `311.1 MiB` | `shared_buffers=256MB`, `work_mem=16MB`, `maintenance_work_mem=128MB` |
| `postgres-airflow` | `postgres:16.16-alpine` | `512m` | `29.5 MiB` | `shared_buffers=64MB`, `work_mem=4MB`, `max_connections=50` |
| `airflow-init` | `ecommerce-pipeline-airflow:2.10.5` | `768m` | `0 MiB` (exits 0) | One-shot `_AIRFLOW_DB_MIGRATE` + admin bootstrap |
| `airflow-scheduler` | `ecommerce-pipeline-airflow:2.10.5` | `1536m` | `230.9 MiB` | `LocalExecutor`, `PARALLELISM=4`, `PARSING_PROCESSES=1` |
| `airflow-webserver` (`--profile ui`) | `ecommerce-pipeline-airflow:2.10.5` | `1024m` | Optional UI profile | `WORKERS=2`, `LOAD_EXAMPLES=false` |
| **Full Local Stack** | — | **4,608 MiB (4.5 GiB)** | — | Fits comfortably on a 16 GiB laptop |
| **Headless CI Stack** (no webserver) | — | **3,584 MiB (3.5 GiB)** | **571.5 MiB** | Fits standard GitHub Actions `ubuntu-latest` runners |

---

## 9. Verification & CI Workflows

1. **Fast validation (`.github/workflows/ci.yml`):**
   - `ruff check .`, `ruff format --check .`, static DAG checks, and Python unit tests (`>=85%` coverage gate).
   - `dbt parse` and `sqlfluff lint dbt/models dbt/snapshots dbt/tests` against a live `postgres:16.16-alpine` service container.
   - Live `postgres:16.16-alpine` integration tests (`tests/test_load.py`).
   - Tracked-file credential pattern scan.
2. **Unmocked end-to-end backfill (`.github/workflows/e2e-backfill.yml`):**
   - Builds the custom Airflow + dbt Docker image and boots the headless Compose stack.
   - Runs `TestAirflowDagBag` inside `airflow-scheduler`.
   - Executes `scripts/verify_e2e_backfill.py` through live Airflow DAG runs:
     - Runs Day 1 (`2024-06-01`) with multi-month historical orders and initial seller/customer locations.
     - Runs Day 2 (`2024-06-02`) with late-arriving order status updates (`shipped -> delivered`, `approved -> canceled`), seller/customer relocations, and 9 intentional bad records across 7 quarantine reason codes.
     - Re-runs Day 1 backfill twice (`2024-06-01` x2) plus `warehouse_maintenance`.
     - Asserts zero duplicates, bit-for-bit identical pre/post-backfill warehouse state, preserved Day 2 order statuses, exact SCD Type 2 `valid_from`/`valid_to` history, exact Parquet quarantine counts and reason codes, `0.00` monetary reconciliation variance, partition pruning in `EXPLAIN (ANALYZE, BUFFERS)`, container RSS within headless limits, and 100% passing `dbt test`.
