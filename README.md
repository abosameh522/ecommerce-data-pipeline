# E-Commerce Data Pipeline & PostgreSQL 16 Warehouse

[![CI](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/ci.yml)
[![E2E Backfill Verification](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/e2e-backfill.yml/badge.svg)](https://github.com/abosameh522/ecommerce-data-pipeline/actions/workflows/e2e-backfill.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![PostgreSQL 16.16](https://img.shields.io/badge/PostgreSQL-16.16-336791.svg)](https://www.postgresql.org/)
[![Airflow 2.10.5](https://img.shields.io/badge/Airflow-2.10.5-017CEE.svg)](https://airflow.apache.org/)
[![dbt 1.10](https://img.shields.io/badge/dbt-1.10-FF694B.svg)](https://www.getdbt.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Date-partitioned batch ELT pipeline and Kimball dimensional data warehouse for the 7-table **Olist Brazilian E-Commerce** dataset (`bulutttt/olist-raw-data`). Built on **PostgreSQL 16.16**, **Apache Airflow 2.10.5 (`LocalExecutor`)**, **dbt-postgres 1.10**, and **Python 3.12** (`psycopg` 3 `COPY` loader, exact `Decimal` contracts, partitioned Parquet quarantine, SCD Type 2 snapshots, and declarative monthly range partitioning).

---

## Architecture Overview

```mermaid
flowchart LR
    Landing["Daily Landing Partition<br/>data/landing/ds=YYYY-MM-DD/<br/>(7 Olist CSVs)"]
    Ingest["ecommerce-ingest<br/>Decimal, Lifecycle, Cross-Batch FK,<br/>Payment Reconciliation"]
    Quarantine["Parquet Quarantine<br/>data/quarantine/batch_date=ds/<br/>rejected_rows.parquet"]
    Audit["audit.dq_audit_log<br/>Upserted by (batch_date, check, table)"]
    Raw["raw.* (PG 16.16)<br/>COPY + TEMP Staging<br/>PK includes batch_date"]
    StgInt["dbt staging.* & intermediate.*<br/>Latest Lifecycle + LAG Effective Dates"]
    Snaps["dbt snapshots.* (SCD2)<br/>snap_customers, snap_sellers"]
    Marts["dbt marts.* (Kimball Star)<br/>Dims + Monthly RANGE Partitioned Facts<br/>+ Reporting Marts"]
    Health["dbt test (203 checks) +<br/>verify_partition_health"]

    Landing --> Ingest
    Ingest -->|Rejected Rows| Quarantine
    Ingest -->|DQ Metrics| Audit
    Ingest -->|Clean Partition| Raw
    Raw --> StgInt
    StgInt --> Snaps
    StgInt --> Marts
    Snaps --> Marts
    Marts --> Health
    Health -->|Partition & Variance Audit| Audit
```

### Core Capabilities

- **Idempotent Date-Partitioned `COPY` Ingestion (`src/ecommerce_pipeline/`):** Validates all 7 source CSVs (`customers`, `sellers`, `products`, `category_translations`, `orders`, `order_items`, `order_payments`) in a single pass, isolates malformed/orphan/mismatched records into `data/quarantine/batch_date=YYYY-MM-DD/rejected_rows.parquet`, atomically replaces only the active `batch_date` in `raw.*` via `DELETE + COPY FROM STDIN` (`TEMP ... ON COMMIT DROP`), and upserts metrics into `audit.dq_audit_log`.
- **Exact Monetary Arithmetic (`contracts.py`, `dbt/tests/assert_numeric_monetary_precision.sql`):** Parses currency strings directly into `decimal.Decimal` quantized to `0.01` (`ROUND_HALF_UP`), loads into `NUMERIC(18, 2)` columns, and verifies via `information_schema.columns` that zero `real` or `double precision` monetary columns exist in the warehouse.
- **Kimball Star Schema & Deterministic SCD Type 2 (`dbt/`):** Tracks full order lifecycles across all 8 statuses without dropping non-delivered orders, derives deterministic `attribute_effective_at` timestamps via `LAG(...) IS DISTINCT FROM (...)` so `dbt snapshot` (`strategy='timestamp'`) stays idempotent during historical backfills, and joins facts point-in-time on `first_batch_date`.
- **Declarative Monthly Partitioning (`dbt/macros/materializations/partitioned_incremental.sql`):** Custom dbt materialization paired with an `is_incremental()` override inspecting `pg_class.relkind = 'p'` to build monthly `RANGE (order_purchase_date)` partitions, propagate `BRIN (pages_per_range = 32)` + composite B-tree indexes across all child partitions, and execute atomic incremental `DELETE + INSERT` merges.
- **Pinned, Resource-Bounded Airflow Runtime (`docker/Dockerfile.airflow`, `docker-compose.yml`):** Bakes `ecommerce_pipeline` into `apache/airflow:slim-2.10.5-python3.12` and isolates `dbt-core==1.10.23` + `dbt-postgres==1.10.2` in `/opt/dbt-venv` with zero runtime `pip install` calls. Explicit `mem_limit` caps keep the full stack at 4.5 GiB (3.5 GiB headless; 571.5 MiB measured RSS after loading full Olist).

---

## Real 7-File Olist Verification Results

Executed end-to-end against the real 7-file Olist dataset (`bulutttt/olist-raw-data`, 2016-09-04 to 2018-10-17) through the live Docker Compose Airflow + dbt + PostgreSQL 16.16 stack (`airflow dags test olist_daily_elt`).

### Ingestion & Quarantine Summary

| Source Table | Raw Input Rows | Quarantined Rows | Loaded `raw.*` Rows | Quarantine Breakdown |
| --- | ---: | ---: | ---: | --- |
| `customers` | 99,441 | 0 | 99,441 | — |
| `sellers` | 3,095 | 0 | 3,095 | — |
| `products` | 32,951 | 0 | 32,951 | — |
| `category_translations` | 71 | 0 | 71 | — |
| `orders` | 99,441 | 449 | 98,992 | 189 `inverted_order_timestamps`, 260 `payment_order_amount_mismatch` |
| `order_items` | 112,650 | 548 | 112,102 | 237 `orphan_item_reference`, 311 `payment_order_amount_mismatch` |
| `order_payments` | 103,886 | 471 | 103,415 | 194 `orphan_payment_order_id`, 277 `payment_order_amount_mismatch` |
| **Total** | **451,535** | **1,468** | **450,067** | Written to `data/quarantine/batch_date=YYYY-MM-DD/rejected_rows.parquet` |

### Warehouse KPIs & Data Quality Checks

| Metric | Verified Value |
| --- | ---: |
| Total Orders (`marts.fct_orders`, all 8 statuses) | **98,992** (`96,034` delivered, `1,104` shipped, `623` canceled, `609` unavailable, `622` other) |
| Order Line Items (`marts.fct_order_items`) | **112,102** |
| Payment Records (`marts.fct_payments`) | **103,415** |
| Gross Merchandise Value (GMV, all clean orders) | **BRL 15,787,396.85** (`13,546,045.65` items + `2,241,351.20` freight) |
| Delivered GMV | **BRL 15,363,997.44** |
| Peak Month (`mart_monthly_sales`) | **2017-11** (`7,532` orders, **BRL 1,178,072.39** GMV) |
| Average Delivery Time / Late Rate (`delivered`) | **12.57 days** / **8.13%** (SP: `5.90%` / `8.76d` vs MA: `19.78%` / `21.61d`) |
| Attached Monthly Partitions (`pg_inherits`) | **25** on `marts.fct_orders`, **24** on `marts.fct_order_items` |
| Fact-to-Fact Reconciliation Variance | **BRL 0.00** (`fct_order_items` -> `fct_orders` and `fct_payments` -> `fct_orders`) |
| Payment-to-Item Variance (98,216 two-sided orders) | **97,904** at exact **0.00** BRL; max **0.04** BRL (<= `0.05` tolerance) |
| dbt Data Tests (`dbt test`) | **203 / 203 passed** (`0` warnings, `0` errors) |
| Measured Headless Container RSS (`docker stats`) | **571.5 MiB** (`postgres-warehouse` 311.1, `airflow-scheduler` 230.9, `postgres-airflow` 29.5) |

---

## PostgreSQL 16.16 Partition-Pruning & Indexing Benchmarks

Measured live against the populated real Olist warehouse on `postgres:16.16-alpine` via `scripts/verify_warehouse_perf.py --assert-pruning --assert-index-usage` and committed in [`reports/benchmark_results.json`](reports/benchmark_results.json). Each query reports the median of 3 runs (after 1 warmup) targeting peak month `2017-11` against disposable unpartitioned heap copies of identical rows (`ANALYZE`d on both sides):

| Query | Table | Partitions Scanned | Baseline -> Partitioned (ms) | Speedup | Shared Blocks (Base -> Part) | Buffer Reduction | Index Used |
| --- | --- | :---: | ---: | ---: | ---: | ---: | :---: |
| `single_month_revenue_sla` | `fct_orders` | **1 / 25** | `17.740 -> 3.445` | **5.15x** | `3,648 -> 273` | **92.52%** | No (pruned Seq Scan) |
| `status_in_month_aggregation` | `fct_orders` | **1 / 25** | `14.928 -> 0.104` | **143.54x** | `3,648 -> 39` | **98.93%** | Yes (Composite B-tree) |
| `customer_history_lookup` | `fct_orders` | 25 / 25 | `26.072 -> 11.084` | **2.35x** | `5,824 -> 2,224` | **61.81%** | Yes (Composite B-tree) |
| `seller_in_month_lookup` | `fct_order_items` | **1 / 24** | `36.226 -> 0.455` | **79.62x** | `3,700 -> 55` | **98.51%** | Yes (Composite B-tree) |
| `submonth_items_window` | `fct_order_items` | **1 / 24** | `16.657 -> 2.729` | **6.10x** | `3,648 -> 280` | **92.32%** | No (pruned Seq Scan) |

---

## Unmocked E2E Backfill Verification

`scripts/verify_e2e_backfill.py` (automated in [`.github/workflows/e2e-backfill.yml`](.github/workflows/e2e-backfill.yml)) exercises the live Docker Compose Airflow + dbt + PostgreSQL 16.16 stack through a full multi-day backfill lifecycle:

1. Generates deterministic Day 1 (`2024-06-01`, 6 months of orders across multiple statuses) and Day 2 (`2024-06-02`, new orders, late `shipped -> delivered` and `approved -> canceled` status updates, 2 customer + 2 seller geographic relocations, and 9 intentional corrupt records across 7 reason codes).
2. Runs `airflow dags test olist_daily_elt` for **Day 1 -> Day 2 -> Day 1 (backfill #1) -> Day 1 (backfill #2)** plus `warehouse_maintenance`.
3. Asserts bit-for-bit identical business-state hashes across all `raw.*`, `snapshots.*`, and `marts.*` tables before and after both Day 1 replays, preserved Day 2 order statuses, exact 2-version non-overlapping SCD2 windows for relocated entities (1 version for unchanged entities), exact 9-row Day 2 Parquet quarantine histogram, `0.00` monetary variance, `NUMERIC(18, 2)` precision, partition pruning, and headless RSS under `3,584 MiB`.

---

## Quickstart

### Prerequisites

- Docker & Docker Compose v2+
- Python 3.12+ (optional for host-side tests and scripts; `uv` recommended for `make install`)

### 1. Configure Environment & Build the Stack

```bash
cp .env.example .env
# On Linux hosts, set AIRFLOW_UID=$(id -u) in .env so bind mounts stay writable
make build
make up-headless   # or: make up (includes Airflow webserver at http://127.0.0.1:8080)
```

### 2. Download Real Olist Data & Run the Daily ELT DAG

```bash
make install
make fetch         # downloads all 7 real Olist CSVs into data/raw/

# Stage a full historical drop (or slice by day via --mode daily-slices)
mkdir -p data/landing/ds=2024-06-01
cp data/raw/*.csv data/landing/ds=2024-06-01/

# Run all 8 tasks of olist_daily_elt inside airflow-scheduler
docker compose exec airflow-scheduler airflow dags test olist_daily_elt 2024-06-01

# Run weekly maintenance (pre-provision upcoming partitions + ANALYZE + audit)
docker compose exec airflow-scheduler airflow dags test warehouse_maintenance 2024-06-01
```

### 3. Run Benchmarks, E2E Backfill Verification, and Tests

```bash
# Partition-pruning & buffer verification (writes reports/benchmark_results.json)
make verify-perf

# Full unmocked Docker E2E backfill verification (Day 1 -> Day 2 -> Day 1 x2)
make verify-e2e

# Host lint, format, unit tests (>=85% coverage gate), and PG16 integration tests
make lint
make format-check
make test
make test-integration

# Tear down containers and volumes
docker compose --profile ui down -v
```

---

## Documentation & CI

- [Warehouse & Batch ELT Architecture](docs/architecture.md) — schema layout, ER diagram, idempotency semantics, quarantine contracts, DAG graphs, and pinned versions.
- [Engineering Design Notes & Trade-Offs](docs/design-notes.md) — concrete rationale for duplicate-PK reconciliation guards, real-Olist one-sided orders, deterministic SCD2 effective dates, custom `partitioned_incremental` materialization, `/opt/dbt-venv` isolation, and `Decimal`/`NUMERIC(18, 2)` enforcement.
- [PostgreSQL 16.16 Benchmark Report](reports/benchmark_results.json) — machine-readable `EXPLAIN (ANALYZE, BUFFERS)` output and partition metadata.
- CI workflows: [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (Ruff, unit + DAG tests, `dbt parse`, SQLFluff against PG16, PG16 integration tests, secret scan) and [`.github/workflows/e2e-backfill.yml`](.github/workflows/e2e-backfill.yml) (unmocked Docker Airflow E2E backfill + `TestAirflowDagBag`).
