# Engineering Design Notes & Trade-Offs

This document records the concrete design decisions, constraints, and real pitfalls encountered while building and verifying the Olist PostgreSQL 16 + Airflow + dbt warehouse.

---

## 1. Skipping Payment Reconciliation for Conflicting Duplicate Child Keys

In `src/ecommerce_pipeline/transform.py`, cross-table payment-to-order reconciliation runs only on `common_orders`:

```python
common_orders = (
    (set(items_clean["order_id"]) & set(payments_clean["order_id"]))
    - dup_item_orders
    - dup_pay_orders
)
```

### Why this matters

Exact duplicate rows (identical across all columns) are deduplicated earlier in `transform()`. However, if an incoming batch contains **conflicting duplicate primary keys**—for example, two `order_items` rows sharing `(order_id, order_item_id)` with different prices, or two `order_payments` rows sharing `(order_id, payment_sequential)` with different amounts—those rows are intentionally left in `clean` so `validate()` raises a hard primary-key conflict failure instead of silently picking a winner.

If reconciliation summed all rows for those orders before `validate()` ran, the duplicate child rows would double-count either `SUM(price + freight_value)` or `SUM(payment_value)`. That order (plus its children) would then be quarantined under `payment_order_amount_mismatch`, masking a genuine primary-key integrity bug as a routine financial discrepancy. Excluding `dup_item_orders | dup_pay_orders` from reconciliation guarantees that primary-key conflicts fail loudly in `validate()`.

### Real-Olist One-Sided Orders in Downstream Reconciliation

Running the full 7-file Olist dataset (`bulutttt/olist-raw-data`) surfaced a second reconciliation edge case that synthetic fixtures missed:

- **775 non-fulfilled orders** (`unavailable`: 603, `canceled`: 164, `created`: 5, `invoiced`: 2, `shipped`: 1) have payment authorization records in `olist_order_payments_dataset.csv` but zero rows in `olist_order_items_dataset.csv` (`item_count = 0`, `gross_order_value = 0.00`).
- **1 delivered order** (`bfbd0f9bdef84302105ad712db648a6c`) has 3 line items and zero rows in `olist_order_payments_dataset.csv` (`total_payment_value = 0.00`).

Because `transform()` intentionally reconciles only orders that carry both items and payments (so cross-day late status updates without re-sent children pass cleanly), those 776 real Olist orders land in `marts.fct_orders` with non-zero `payment_variance`. Both `dbt/tests/assert_payment_order_reconciliation.sql` and `verify_partition_health` in `dags/olist_daily_elt.py` therefore split the check into two strict invariants:

1. **Across every order in `marts.fct_orders`:** `fct_orders.total_payment_value` must equal `SUM(fct_payments.payment_value)` with exact `0.00` variance (and `assert_order_items_sum_matches_fct_orders.sql` enforces `0.00` variance against `SUM(fct_order_items.gross_item_value)`).
2. **Across every order that has both line items (`item_count > 0`) and payment records:** `ABS(payment_variance)` must remain within `payment_reconciliation_tolerance` (`0.05` BRL by default; `0.00` on clean E2E fixtures).

On the real Olist dataset, 97,904 of 98,216 two-sided orders reconcile to `0.00` BRL and the remaining 312 sit between `0.01` and `0.04` BRL due to source rounding, while 260 orders exceeding `0.05` BRL are atomically quarantined with their items and payments.

---

## 2. Deterministic SCD Type 2 Effective Dates & Point-in-Time Joins

### Problem with Wall-Clock Timestamps on Backfills

`dbt snapshot` with `strategy='timestamp'` compares a source table's `updated_at` column against the snapshot's latest `dbt_valid_from`. Using `CURRENT_TIMESTAMP`, `ingested_at`, or raw `batch_date` breaks backfill idempotency in two ways:

- Re-delivering an unchanged customer or seller on Day 2 bumps `ingested_at` / `batch_date`, opening spurious SCD2 versions even when no tracked attribute changed.
- Re-running Day 1 (`2024-06-01`) after Day 2 (`2024-06-02`) produces a fresh `ingested_at` newer than Day 2, which would revert relocated entities back to Day 1 attributes.

### Solution: `LAG(...) IS DISTINCT FROM (...)` over Partition-Keyed `raw.*`

Every `raw.*` table includes `batch_date` in its primary key, so re-running Day 1 replaces only Day 1's slice and leaves Day 2 intact. `int_customers_current` and `int_sellers_current` then scan the full `raw` history for each entity ordered by `batch_date ASC`:

1. Compare tracked geographic columns (`zip_code_prefix`, `city`, `state`) against the previous slice using row-value `LAG(...) IS DISTINCT FROM (...)`.
2. Assign a monotonically increasing `version_num` via a running `SUM(is_change_row)`.
3. Compute `MIN(batch_date) OVER (PARTITION BY entity_id, version_num)` as `effective_batch_date` and cast `(effective_batch_date::timestamp at time zone 'UTC')` as `attribute_effective_at`.
4. Select `latest_rn = 1` (`ORDER BY batch_date DESC`).

Because `effective_batch_date` is derived purely from the ordered history of business dates in `raw.*`:

- Unchanged re-deliveries keep their original Day 1 `attribute_effective_at`, so `dbt snapshot` is a no-op.
- Genuine relocations on Day 2 advance `attribute_effective_at` to `2024-06-02 00:00:00+00`, closing version 1 (`valid_to = 2024-06-02 00:00:00+00`) and opening version 2.
- Backfilling Day 1 after Day 2 yields the exact same `int_*_current` result set, keeping `snap_customers` and `snap_sellers` strictly idempotent.

### Why Facts Join Point-in-Time on `first_batch_date`

`fct_orders`, `fct_order_items`, and `fct_payments` join `dim_customers` and `dim_sellers` on:

```sql
(o.first_batch_date::timestamp at time zone 'UTC') >= c.valid_from
and (
    (o.first_batch_date::timestamp at time zone 'UTC') < c.valid_to
    or c.valid_to is null
)
```

Joining on `order_purchase_timestamp` fails whenever historical data (such as 2016–2018 Olist orders) is ingested under a current logical `batch_date` (for example `2024-06-01`): every `order_purchase_timestamp` predates `valid_from = 2024-06-01 00:00:00+00`, turning every dimension foreign key into `NULL`. Anchoring on `first_batch_date` matches the exact SCD2 validity timeline, prevents join fan-out when an entity later relocates on Day 2, and remains unchanged if a late order status update arrives on Day 2 (`last_batch_date` advances, `first_batch_date` stays fixed).

---

## 3. Custom `partitioned_incremental` Materialization & `is_incremental()` Override

PostgreSQL 16 declarative range partitioning cannot be created via `CREATE TABLE ... AS SELECT`, which is what dbt's built-in `incremental` materialization runs on initial builds and `--full-refresh`.

### Why `is_incremental()` Had to Be Overridden

dbt's stock `is_incremental()` macro returns `true` only when `model.config.materialized == 'incremental'`. For a custom materialization named `partitioned_incremental`, stock `is_incremental()` always returns `false`, which would force full-table scans on every incremental run.

`dbt/macros/is_incremental.sql` overrides `is_incremental()` to support `partitioned_incremental` and explicitly inspects `pg_catalog.pg_class.relkind`:

- If the target table does not exist, `--full-refresh` was requested, or `relkind != 'p'` (for example, an unpartitioned heap table from a prior schema), `is_incremental()` returns `false` so the full query executes and the materialization rebuilds a declarative partitioned parent (`relkind = 'p'`).
- Once `relkind = 'p'` exists, `is_incremental()` returns `true`, enabling the configurable `incremental_lookback_days` filter (default `3` days around `var("batch_date")`).

### Partition Provisioning, Indexes, and Storage Trade-Off

Inside `dbt/macros/materializations/partitioned_incremental.sql`:

1. The model query executes into a temporary table (`tmp_relation`), and column types are introspected from `pg_catalog.pg_attribute` via `format_type(atttypid, atttypmod)`.
2. On initial build or `--full-refresh`, the parent table is created with `PARTITION BY RANGE (order_purchase_date)` and a composite primary key containing the partition column (`(order_id, order_purchase_date)` on `fct_orders`; `(order_id, order_item_id, order_purchase_date)` on `fct_order_items`).
3. Parent-level indexes are declared once and automatically propagated by PostgreSQL 16 to every attached child partition:
   - `BRIN (order_purchase_date) WITH (pages_per_range = 32)` on both fact tables (compact range metadata for time-ordered loads).
   - Composite B-tree `(customer_sk, order_purchase_date)` and `(order_status, order_purchase_date)` on `fct_orders`.
   - Composite B-tree `(seller_sk, order_purchase_date)` and `(product_sk, order_purchase_date)` on `fct_order_items`.
4. `ensure_monthly_partitions` creates any missing `<table_name>_yYYYYmMM` child partitions for distinct months in `tmp_relation`, followed by an atomic `DELETE ... USING tmp_relation` + `INSERT` against the parent table.

**Trade-off:** Partition metadata plus per-month B-tree/BRIN indexes increase total relation size relative to an unpartitioned, unindexed heap baseline (on real Olist: `fct_orders` is 47.2 MiB vs 28.5 MiB; `fct_order_items` is 54.0 MiB vs 28.5 MiB). In return, live `EXPLAIN (ANALYZE, BUFFERS)` benchmarks in `reports/benchmark_results.json` confirm 92.3%–98.9% shared-buffer reductions and 5.15x–143.54x speedups on single-month queries by pruning 23–24 of 24–25 monthly partitions.

---

## 4. Container Isolation (`/opt/dbt-venv`), `AIRFLOW_UID`, and CI SQLFluff

### Isolating dbt Inside the Airflow Image

`docker/Dockerfile.airflow` builds on `apache/airflow:slim-2.10.5-python3.12`. Installing `dbt-core==1.10.23` and `dbt-postgres==1.10.2` directly into Airflow's Python environment collides with Airflow 2.10.5's constraints file (notably `pydantic`, `packaging`, and `protobuf`). Creating a dedicated virtualenv at `/opt/dbt-venv` during image build keeps both dependency trees pinned and decoupled while maintaining zero runtime `pip install` calls inside containers or DAG tasks.

`olist_daily_elt` invokes `/opt/dbt-venv/bin/dbt` via `BashOperator(append_env=True)` with `DBT_TARGET_PATH=/tmp/dbt-target` and `DBT_LOG_PATH=/tmp/dbt-logs` so `./dbt` can stay bind-mounted read-only (`:ro`).

### Supporting Arbitrary `AIRFLOW_UID` via Built-In `/entrypoint`

Bind-mounting host `./data` and `./logs` directories into Linux containers causes permission errors if container processes run as UID `50000` while the host user (or GitHub Actions runner) owns the directory under UID `1000` or `1001`. Rather than writing a custom root wrapper entrypoint, `docker-compose.yml` sets `user: "${AIRFLOW_UID:-50000}:0"` and relies on Airflow's built-in `/entrypoint`, while `Dockerfile.airflow` assigns group `0` (`chown -R airflow:0` and `chmod -R g=u`) to `/app`, `/opt/dbt-venv`, `/opt/airflow/dags`, and `/opt/airflow/dbt`. `airflow-init` runs one-shot migrations via `_AIRFLOW_DB_MIGRATE: "true"` and exits `0`.

### Why `LocalExecutor` and Explicit Memory Limits

Choosing `LocalExecutor` backed by a separate `postgres-airflow` database avoids the memory overhead of Celery workers and a Redis broker. Every service in `docker-compose.yml` carries an explicit `mem_limit`:

- Full local stack (with `airflow-webserver` under `--profile ui`): **4,608 MiB (4.5 GiB)** hard cap.
- Headless CI stack: **3,584 MiB (3.5 GiB)** hard cap; measured RSS immediately after ingesting the full real Olist dataset and running 203 dbt tests + `verify_warehouse_perf.py` was **571.5 MiB** total (`postgres-warehouse`: 311.1 MiB, `airflow-scheduler`: 230.9 MiB, `postgres-airflow`: 29.5 MiB).

### Why SQLFluff Requires a Live PostgreSQL Service in CI

`.sqlfluff` configures `templater = dbt` so SQLFluff lints compiled dbt models, snapshots, and singular tests rather than flagging Jinja blocks as syntax errors. Under `sqlfluff-templater-dbt==4.6.1`, dbt initializes the `postgres` adapter and evaluates macros (`adapter.get_relation`, `is_incremental()`) during project compilation. Consequently, the `sql-and-dbt` job in `.github/workflows/ci.yml` attaches a `postgres:16.16-alpine` service container so both `dbt parse` and `sqlfluff lint dbt/models dbt/snapshots dbt/tests` run deterministically without stubbing out adapters.

---

## 5. End-to-End Exact Monetary Precision (`Decimal` to `NUMERIC(18, 2)`)

Binary IEEE-754 floats introduce cent-level rounding drift when aggregating multi-item orders and split payments. The pipeline enforces fixed-point decimal arithmetic across every layer:

1. **Extraction (`extract.py`):** Reads all CSV columns as `dtype="string"` with `keep_default_na=False` and `encoding="utf-8-sig"`, preventing pandas from auto-coercing numeric columns into `float64`.
2. **Parsing & Quantization (`contracts.py`):** `parse_decimal_money()` explicitly rejects Python `float` instances, parses raw strings into `decimal.Decimal`, enforces `0 <= value < 10^16` (fitting `NUMERIC(18, 2)`), and quantizes to `Decimal("0.01")` using `ROUND_HALF_UP`.
3. **Validation (`validate.py`):** Asserts every monetary column holds valid `Decimal` objects with zero `float` leakage before database loading begins.
4. **Loading & SQL (`load.py`, `sql/init_warehouse.sql`, `dbt/`):** Streams exact decimal strings via `COPY FROM STDIN` into `NUMERIC(18, 2)` raw tables and casts every derived monetary expression in dbt explicitly to `::numeric(18, 2)`.
5. **Catalog Verification (`dbt/tests/assert_numeric_monetary_precision.sql`):** Queries `information_schema.columns` across `raw`, `staging`, `intermediate`, and `marts` on every run, failing the pipeline if any `real` or `double precision` column appears or if any monetary column in `marts` deviates from `numeric(18, 2)`.
