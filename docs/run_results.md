# Full-Data Verification & PostgreSQL 16 Benchmark Log

Verified end-to-end against Docker `postgres:16-alpine` (**PostgreSQL 16.16**) on Python 3.12 (`psycopg` 3, `pandas`, `pyarrow`, `pytest`). Machine-readable timings and `EXPLAIN (ANALYZE, BUFFERS)` metrics are committed in [`../reports/benchmark_results.json`](../reports/benchmark_results.json).

## 1. Real Olist Source Reconciliation (`bulutttt/olist-raw-data`)

| Source Table | Raw Input Rows | Duplicates | Quarantined | Non-Delivered Excluded | Loaded Warehouse Rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Customers (`dim_customers`) | 99,441 | 0 | 0 | 0 | 99,441 |
| Products (`dim_products`) | 32,951 | 0 | 0 | 0 | 32,951 |
| Calendar Dates (`dim_date`) | — | — | — | — | 612 |
| Orders (` delivered` filter) | 99,441 | 0 | 0 | 2,963 | 96,478 |
| Order Items (`fact_orders`) | 112,650 | 0 | 0 | 2,453 | 110,197 |
| Order Payments (`fact_payments`) | 103,886 | 0 | 0 | 3,130 | 100,756 |
| Category Translations | 71 | 0 | 0 | 0 | 71 |

- **Total Star-Schema Rows Loaded:** **343,957** (plus **826,651** warehouse rows on the 250,000-order scaled synthetic benchmark).
- **Idempotency & SCD1 Upsert Behavior:** Native `COPY ... FROM STDIN` streams 50k-row chunks into `TEMP ... ON COMMIT DROP` staging tables and merges via `INSERT ... ON CONFLICT DO UPDATE`, stamping `load_batch_id` and `loaded_at` while updating changed dimension attributes cleanly and keeping re-runs idempotent.
- **Quarantine Sink:** Any dirty/malformed records (tested via `--dirty-rate` fault injection and unit suites) are written to `data/quarantine/rejected_rows.parquet` with `source_table` and `rejection_reason` rather than silently dropped.

## 2. Verified Real Olist SQL KPIs

All analytical statements in [`../sql/analytics_queries.sql`](../sql/analytics_queries.sql) and [`../sql/intermediate_analytics.sql`](../sql/intermediate_analytics.sql) were executed against the populated PostgreSQL 16 warehouse:

| Metric | Measured Value |
| --- | ---: |
| Delivered Orders (`fact_orders`) | 96,478 |
| Order Items Sold | 110,197 |
| Item Revenue (excl. freight) | BRL 13,221,498.11 |
| Freight Revenue | BRL 2,198,275.64 |
| Gross Merchandise Value (GMV) | BRL 15,419,773.75 |
| Average Item Value per Order | BRL 137.04 |
| Top Revenue Category (`health_beauty`) | BRL 1,233,131.72 |
| Average Delivery Time | 12.47 days |
| Late Delivery Rate | 8.11% (`5.89%` SP vs `19.67%` MA) |

| Payment Type | Records | Payment Total (BRL) |
| --- | ---: | ---: |
| `credit_card` | 74,586 | 12,101,094.88 |
| `boleto` | 19,191 | 2,769,932.58 |
| `voucher` | 5,493 | 343,013.19 |
| `debit_card` | 1,486 | 208,421.12 |

All charts in [`../docs/images/`](../docs/images/) (`architecture.png`, `copy_vs_executemany_benchmark.png`, `revenue_and_sla_analytics.png`, `category_affinity_and_payments.png`) were generated directly from these verified runs.

## 3. Automated Regression & Integration Coverage

- **47 passed tests (50 subtests)** across `pytest` (42 unit tests + 5 live PostgreSQL 16 integration tests in `tests/test_load.py`), achieving **98.09% line coverage** (`--cov-fail-under=85` enforced in GitHub Actions CI alongside a live `postgres:16-alpine` service container).
- `ruff check .` passes with **0 errors**.
