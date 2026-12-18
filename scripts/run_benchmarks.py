#!/usr/bin/env python3
"""Run real PostgreSQL 16 benchmarks (COPY vs executemany & EXPLAIN ANALYZE) and capture Olist analytics.

Usage:
    TEST_DATABASE_URL=postgresql://postgres:bench_pass@127.0.0.1:5439/ecommerce_bench \
        .venv/bin/python scripts/run_benchmarks.py
"""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import psycopg
from psycopg import sql

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR / "scripts"))

from fetch_data import download_olist_csvs, generate_olist_csvs  # noqa: E402

from ecommerce_pipeline.extract import extract  # noqa: E402
from ecommerce_pipeline.load import load  # noqa: E402
from ecommerce_pipeline.quality_monitor import persist_validation_report  # noqa: E402
from ecommerce_pipeline.transform import transform  # noqa: E402
from ecommerce_pipeline.validate import validate  # noqa: E402

SECONDARY_INDEXES = [
    ("idx_dim_customers_unique_id", "CREATE INDEX IF NOT EXISTS idx_dim_customers_unique_id ON dim_customers (customer_unique_id)"),
    ("idx_dim_customers_state", "CREATE INDEX IF NOT EXISTS idx_dim_customers_state ON dim_customers (state)"),
    ("idx_dim_products_category", "CREATE INDEX IF NOT EXISTS idx_dim_products_category ON dim_products (category)"),
    ("idx_fact_orders_date_product", "CREATE INDEX IF NOT EXISTS idx_fact_orders_date_product ON fact_orders (date_key, product_key)"),
    ("idx_fact_orders_customer", "CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON fact_orders (customer_key)"),
    ("idx_fact_orders_product", "CREATE INDEX IF NOT EXISTS idx_fact_orders_product ON fact_orders (product_key)"),
    ("idx_fact_orders_seller", "CREATE INDEX IF NOT EXISTS idx_fact_orders_seller ON fact_orders (seller_id)"),
    ("idx_fact_orders_late", "CREATE INDEX IF NOT EXISTS idx_fact_orders_late ON fact_orders (is_late_delivery) WHERE is_late_delivery IS NOT NULL"),
    ("idx_fact_payments_customer", "CREATE INDEX IF NOT EXISTS idx_fact_payments_customer ON fact_payments (customer_key)"),
    ("idx_fact_payments_date", "CREATE INDEX IF NOT EXISTS idx_fact_payments_date ON fact_payments (date_key)"),
    ("idx_fact_payments_type", "CREATE INDEX IF NOT EXISTS idx_fact_payments_type ON fact_payments (payment_type)"),
]


def _make_connector(db_url: str, schema: str):
    def _connect():
        return psycopg.connect(db_url, options=f"-c search_path={schema}")

    return _connect


def _reset_schema(admin: psycopg.Connection[Any], schema: str) -> None:
    admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
    admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))


def benchmark_load(
    admin: psycopg.Connection[Any],
    db_url: str,
    schema: str,
    clean: dict[str, Any],
    method: str,
) -> dict[str, Any]:
    _reset_schema(admin, schema)
    total_rows = sum(
        len(clean[k]) for k in ("customers", "products", "dates", "items", "payments")
    )
    with patch("ecommerce_pipeline.load.connect", _make_connector(db_url, schema)):
        t0 = time.perf_counter()
        inserted = load(clean, method=method, batch_id=f"bench_{method}")
        elapsed = time.perf_counter() - t0
    return {
        "method": method,
        "total_rows": total_rows,
        "inserted_by_table": inserted,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(total_rows / max(elapsed, 1e-6), 1),
    }


def _explain_query(conn: psycopg.Connection[Any], query: str, runs: int = 3) -> dict[str, Any]:
    """Run EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) multiple times and take the median execution time."""
    exec_times: list[float] = []
    plan_nodes: list[str] = []
    shared_hit = 0
    shared_read = 0
    for _ in range(runs):
        with conn.cursor() as cur:
            cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}")
            plan_json = cur.fetchone()[0][0]
            exec_times.append(float(plan_json["Execution Time"]))
            plan = plan_json["Plan"]
            shared_hit = int(plan.get("Shared Hit Blocks", 0))
            shared_read = int(plan.get("Shared Read Blocks", 0))
            plan_nodes = _collect_scan_types(plan)
    exec_times.sort()
    return {
        "execution_time_ms": round(exec_times[len(exec_times) // 2], 3),
        "shared_hit_blocks": shared_hit,
        "shared_read_blocks": shared_read,
        "scan_types": sorted(set(plan_nodes)),
    }


def _collect_scan_types(node: dict[str, Any]) -> list[str]:
    scans: list[str] = []
    nt = node.get("Node Type", "")
    if "Scan" in nt:
        idx = node.get("Index Name")
        scans.append(f"{nt}({idx})" if idx else nt)
    for child in node.get("Plans", []):
        scans.extend(_collect_scan_types(child))
    return scans


def run_explain_benchmarks(db_url: str, schema: str) -> list[dict[str, Any]]:
    """Measure real EXPLAIN (ANALYZE, BUFFERS) before and after secondary indexes."""
    with psycopg.connect(db_url, autocommit=True, options=f"-c search_path={schema}") as conn:
        # Pick a real customer_unique_id with multiple orders for selective lookup
        sample_cust = conn.execute(
            """
            SELECT c.customer_unique_id
            FROM dim_customers c
            GROUP BY c.customer_unique_id
            HAVING COUNT(*) >= 2
            LIMIT 1
            """
        ).fetchone()[0]
        sample_seller = conn.execute(
            "SELECT seller_id FROM fact_orders WHERE seller_id IS NOT NULL LIMIT 1"
        ).fetchone()[0]

        queries = [
            (
                "monthly_window_category_revenue",
                "Composite index (date_key, product_key) on fact_orders",
                """
                SELECT p.category, COUNT(*) AS items, SUM(f.total_amount) AS revenue
                FROM fact_orders f
                JOIN dim_products p ON p.product_key = f.product_key
                WHERE f.date_key BETWEEN 20240101 AND 20240131
                GROUP BY p.category
                ORDER BY revenue DESC
                """,
            ),
            (
                "voucher_payments_by_state",
                "Secondary index (payment_type) on fact_payments",
                """
                SELECT c.state, COUNT(*) AS txns, SUM(fp.payment_amount) AS total
                FROM fact_payments fp
                JOIN dim_customers c ON c.customer_key = fp.customer_key
                WHERE fp.payment_type = 'voucher'
                GROUP BY c.state
                ORDER BY total DESC
                """,
            ),
            (
                "monthly_payments_range",
                "Secondary index (date_key) on fact_payments",
                """
                SELECT payment_type, COUNT(*) AS txns, SUM(payment_amount) AS total
                FROM fact_payments
                WHERE date_key BETWEEN 20240601 AND 20240630
                GROUP BY payment_type
                """,
            ),
            (
                "late_delivery_sla_filter",
                "Partial index (is_late_delivery) on fact_orders",
                """
                SELECT c.state, COUNT(*) AS late_items, ROUND(AVG(f.delivery_days), 2) AS avg_days
                FROM fact_orders f
                JOIN dim_customers c ON c.customer_key = f.customer_key
                WHERE f.is_late_delivery IS TRUE
                GROUP BY c.state
                ORDER BY late_items DESC
                """,
            ),
            (
                "repeat_customer_history_lookup",
                "Indexes (customer_unique_id) + (customer_key)",
                f"""
                SELECT f.order_id, f.date_key, f.total_amount, f.delivery_days
                FROM dim_customers c
                JOIN fact_orders f ON f.customer_key = c.customer_key
                WHERE c.customer_unique_id = '{sample_cust}'
                """,
            ),
            (
                "seller_performance_lookup",
                "Secondary index (seller_id) on fact_orders",
                f"""
                SELECT COUNT(DISTINCT order_id) AS orders, SUM(total_amount) AS revenue
                FROM fact_orders
                WHERE seller_id = '{sample_seller}'
                """,
            ),
        ]

        # 1. Drop secondary indexes and ANALYZE
        for idx_name, _ in SECONDARY_INDEXES:
            conn.execute(sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(idx_name)))
        conn.execute("ANALYZE")

        before_results = {name: _explain_query(conn, q) for name, _, q in queries}

        # 2. Recreate all secondary/composite indexes and ANALYZE
        for _, ddl in SECONDARY_INDEXES:
            conn.execute(ddl)
        conn.execute("ANALYZE")

        after_results = {name: _explain_query(conn, q) for name, _, q in queries}

        summary = []
        for name, target_idx, _ in queries:
            b = before_results[name]
            a = after_results[name]
            speedup = round(b["execution_time_ms"] / max(a["execution_time_ms"], 0.001), 2)
            summary.append(
                {
                    "query": name,
                    "target_index": target_idx,
                    "before_ms": b["execution_time_ms"],
                    "after_ms": a["execution_time_ms"],
                    "speedup_x": speedup,
                    "before_scans": b["scan_types"],
                    "after_scans": a["scan_types"],
                }
            )
        return summary


def collect_olist_analytics(db_url: str, schema: str) -> dict[str, Any]:
    """Run all analytics SQL scripts on real Olist warehouse and capture key metrics for README & charts."""
    with psycopg.connect(db_url, options=f"-c search_path={schema}") as conn:
        with conn.cursor() as cur:
            # Verify both SQL files execute cleanly end-to-end
            for sql_file in ("sql/analytics_queries.sql", "sql/intermediate_analytics.sql"):
                cur.execute((PROJECT_DIR / sql_file).read_text())
                while cur.nextset():
                    pass

            # Core KPIs
            cur.execute(
                """
                SELECT
                    COUNT(DISTINCT order_id),
                    COUNT(*),
                    ROUND(SUM(total_amount), 2),
                    ROUND(SUM(freight_value), 2),
                    ROUND(SUM(total_amount + freight_value), 2),
                    ROUND(AVG(delivery_days), 2),
                    ROUND(
                        100.0 * COUNT(DISTINCT order_id) FILTER (WHERE is_late_delivery IS TRUE)
                        / NULLIF(COUNT(DISTINCT order_id) FILTER (WHERE is_late_delivery IS NOT NULL), 0),
                        2
                    )
                FROM fact_orders
                """
            )
            orders, items, item_rev, freight_rev, gross_rev, avg_deliv, late_rate = cur.fetchone()
            payments_cnt = cur.execute("SELECT COUNT(*) FROM fact_payments").fetchone()[0]
            customers_cnt = cur.execute("SELECT COUNT(*) FROM dim_customers").fetchone()[0]
            products_cnt = cur.execute("SELECT COUNT(*) FROM dim_products").fetchone()[0]
            dates_cnt = cur.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0]

            # Monthly revenue & SLA
            monthly = [
                {
                    "month": str(r[0]),
                    "orders": int(r[1]),
                    "items_sold": int(r[2]),
                    "item_revenue": float(r[3]),
                    "freight_revenue": float(r[4]),
                    "avg_delivery_days": float(r[5]) if r[5] is not None else None,
                    "late_delivery_rate_pct": float(r[6]) if r[6] is not None else None,
                }
                for r in cur.execute(
                    """
                    SELECT month, orders, items_sold, item_revenue, freight_revenue,
                           avg_delivery_days, late_delivery_rate_pct
                    FROM monthly_sales_summary
                    ORDER BY month
                    """
                ).fetchall()
            ]

            # Top 10 categories
            top_categories = [
                {
                    "category": r[0],
                    "orders": int(r[1]),
                    "item_revenue": float(r[2]),
                }
                for r in cur.execute(
                    """
                    SELECT p.category, COUNT(DISTINCT f.order_id), ROUND(SUM(f.total_amount), 2)
                    FROM fact_orders f
                    JOIN dim_products p ON p.product_key = f.product_key
                    GROUP BY p.category
                    ORDER BY 3 DESC
                    LIMIT 10
                    """
                ).fetchall()
            ]

            # State delivery SLA (top states with >= 500 orders)
            state_sla = [
                {
                    "state": r[0],
                    "total_orders": int(r[1]),
                    "late_orders": int(r[2]),
                    "late_delivery_rate_pct": float(r[3]),
                    "avg_delivery_days": float(r[4]),
                }
                for r in cur.execute(
                    """
                    SELECT state, total_orders, late_orders, late_delivery_rate_pct, avg_delivery_days
                    FROM delivery_sla_summary
                    WHERE total_orders >= 500
                    ORDER BY late_delivery_rate_pct DESC
                    """
                ).fetchall()
            ]

            # Payment methods
            payments = [
                {
                    "payment_type": r[0],
                    "transactions": int(r[1]),
                    "total_payment_amount": float(r[2]),
                    "avg_installments": float(r[3]),
                }
                for r in cur.execute(
                    """
                    SELECT payment_type, transactions, ROUND(total_payment_amount, 2), avg_installments
                    FROM payment_method_summary
                    ORDER BY total_payment_amount DESC
                    """
                ).fetchall()
            ]

            # Fixed Query #4: Repeat category purchasers
            repeat_cat_rows = cur.execute(
                """
                WITH customer_category_orders AS (
                    SELECT DISTINCT
                        c.customer_unique_id,
                        p.category,
                        f.order_id
                    FROM fact_orders f
                    JOIN dim_customers c ON c.customer_key = f.customer_key
                    JOIN dim_products p ON p.product_key = f.product_key
                ),
                repeat_pairs AS (
                    SELECT a.customer_unique_id, a.category
                    FROM customer_category_orders a
                    JOIN customer_category_orders b
                        ON a.customer_unique_id = b.customer_unique_id
                        AND a.category = b.category
                        AND a.order_id < b.order_id
                )
                SELECT cco.customer_unique_id, cco.category, COUNT(DISTINCT cco.order_id) AS times_purchased
                FROM customer_category_orders cco
                WHERE EXISTS (
                    SELECT 1 FROM repeat_pairs rp
                    WHERE rp.customer_unique_id = cco.customer_unique_id
                      AND rp.category = cco.category
                )
                GROUP BY cco.customer_unique_id, cco.category
                ORDER BY times_purchased DESC, cco.customer_unique_id
                LIMIT 15
                """
            ).fetchall()

            # Query #5: Co-purchased categories
            affinity_rows = cur.execute(
                """
                WITH order_categories AS (
                    SELECT DISTINCT f.order_id, p.category
                    FROM fact_orders f
                    JOIN dim_products p ON p.product_key = f.product_key
                ),
                category_pairs AS (
                    SELECT a.category AS category_a, b.category AS category_b,
                           COUNT(DISTINCT a.order_id) AS co_purchase_count
                    FROM order_categories a
                    JOIN order_categories b
                        ON a.order_id = b.order_id AND a.category < b.category
                    GROUP BY a.category, b.category
                )
                SELECT category_a, category_b, co_purchase_count
                FROM category_pairs
                WHERE co_purchase_count >= 5
                ORDER BY co_purchase_count DESC
                LIMIT 10
                """
            ).fetchall()

    return {
        "kpis": {
            "delivered_orders": int(orders),
            "order_items": int(items),
            "payments": int(payments_cnt),
            "customers": int(customers_cnt),
            "products": int(products_cnt),
            "dates": int(dates_cnt),
            "item_revenue_brl": float(item_rev),
            "freight_revenue_brl": float(freight_rev),
            "gross_revenue_brl": float(gross_rev),
            "average_order_value_brl": round(float(item_rev) / max(int(orders), 1), 2),
            "avg_delivery_days": float(avg_deliv),
            "late_delivery_rate_pct": float(late_rate),
        },
        "monthly": monthly,
        "top_categories": top_categories,
        "state_sla": state_sla,
        "payments": payments,
        "repeat_category_purchasers_top15_count": len(repeat_cat_rows),
        "repeat_category_purchasers_sample": [
            {"customer_unique_id": r[0], "category": r[1], "times_purchased": int(r[2])}
            for r in repeat_cat_rows[:5]
        ],
        "category_affinity_top10": [
            {"category_a": r[0], "category_b": r[1], "co_purchase_count": int(r[2])}
            for r in affinity_rows
        ],
    }


def main() -> int:
    db_url = os.environ["TEST_DATABASE_URL"]
    raw_dir = PROJECT_DIR / "data/raw"
    synth_dir = PROJECT_DIR / "data/synthetic"

    print("1. Downloading real Olist CSVs from HuggingFace...")
    olist_raw_counts = download_olist_csvs(raw_dir)
    olist_raw = extract(raw_dir)
    olist_clean, olist_report = transform(
        olist_raw, quarantine_path=PROJECT_DIR / "data/quarantine/rejected_rows.parquet"
    )
    olist_val_report = validate(olist_clean)
    print(f"   Real Olist validated ({len(olist_val_report.checks)} checks passed).")

    print("2. Generating 250,000-order scaled synthetic dataset...")
    synth_raw_counts = generate_olist_csvs(synth_dir, n_orders=250_000, seed=42)
    synth_raw = extract(synth_dir)
    synth_clean, synth_report = transform(synth_raw)
    validate(synth_clean)
    print("   250k synthetic dataset validated.")

    with psycopg.connect(db_url, autocommit=True) as admin:
        pg_version = admin.execute("SHOW server_version").fetchone()[0]
        print(f"3. Connected to PostgreSQL {pg_version}. Benchmarking Real Olist load...")
        olist_copy = benchmark_load(admin, db_url, "bench_olist_copy", olist_clean, "copy")
        olist_exec = benchmark_load(admin, db_url, "bench_olist_exec", olist_clean, "executemany")
        olist_speedup = round(
            olist_exec["elapsed_seconds"] / max(olist_copy["elapsed_seconds"], 1e-6), 2
        )
        print(
            f"   Real Olist ({olist_copy['total_rows']:,} rows): "
            f"COPY={olist_copy['elapsed_seconds']}s ({olist_copy['rows_per_second']:,.0f} rows/s) vs "
            f"executemany={olist_exec['elapsed_seconds']}s ({olist_exec['rows_per_second']:,.0f} rows/s) "
            f"-> {olist_speedup}x speedup"
        )

        # Persist quality checks once on Real Olist schema
        with psycopg.connect(db_url, options="-c search_path=bench_olist_copy") as qconn:
            persist_validation_report(olist_val_report, qconn, load_batch_id="bench_copy")
            qconn.commit()

        print("4. Collecting Real Olist analytics from PostgreSQL...")
        olist_analytics = collect_olist_analytics(db_url, "bench_olist_copy")

        print("5. Benchmarking 250k Scaled Synthetic load (COPY vs executemany)...")
        synth_copy = benchmark_load(admin, db_url, "bench_250k_copy", synth_clean, "copy")
        synth_exec = benchmark_load(admin, db_url, "bench_250k_exec", synth_clean, "executemany")
        synth_speedup = round(
            synth_exec["elapsed_seconds"] / max(synth_copy["elapsed_seconds"], 1e-6), 2
        )
        print(
            f"   250k Scaled ({synth_copy['total_rows']:,} rows): "
            f"COPY={synth_copy['elapsed_seconds']}s ({synth_copy['rows_per_second']:,.0f} rows/s) vs "
            f"executemany={synth_exec['elapsed_seconds']}s ({synth_exec['rows_per_second']:,.0f} rows/s) "
            f"-> {synth_speedup}x speedup"
        )

        print("6. Running real EXPLAIN (ANALYZE, BUFFERS) before/after secondary indexes on 250k warehouse...")
        explain_results = run_explain_benchmarks(db_url, "bench_250k_copy")
        for r in explain_results:
            print(
                f"   {r['query']}: {r['before_ms']}ms -> {r['after_ms']}ms ({r['speedup_x']}x)"
            )

        # Clean up benchmark schemas
        for s in ("bench_olist_copy", "bench_olist_exec", "bench_250k_copy", "bench_250k_exec"):
            admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))

    output = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "postgresql_version": pg_version,
        "datasets": {
            "real_olist": {
                "source": "HuggingFace bulutttt/olist-raw-data",
                "raw_row_counts": olist_raw_counts,
                "transform_report": olist_report,
            },
            "scaled_synthetic_250k": {
                "source": "scripts/fetch_data.py --source synthetic --orders 250000 --seed 42",
                "raw_row_counts": synth_raw_counts,
                "transform_report": synth_report,
            },
        },
        "load_benchmarks": {
            "real_olist": {
                "copy": olist_copy,
                "executemany": olist_exec,
                "speedup_x": olist_speedup,
            },
            "scaled_synthetic_250k": {
                "copy": synth_copy,
                "executemany": synth_exec,
                "speedup_x": synth_speedup,
            },
        },
        "explain_analyze_250k": explain_results,
        "real_olist_analytics": olist_analytics,
    }

    report_path = PROJECT_DIR / "reports/benchmark_results.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(output, indent=2))
    print(f"Saved real benchmark results to {report_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
