"""PostgreSQL 16 integration tests for COPY staging upsert, executemany, views, and SQL analytics."""

from __future__ import annotations

import os
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import psycopg
from psycopg import sql
from sample_data import raw_tables, source_id

from ecommerce_pipeline.load import load
from ecommerce_pipeline.quality_monitor import persist_validation_report
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate

PROJECT_DIR = Path(__file__).resolve().parents[1]


@unittest.skipUnless(
    os.getenv("TEST_DATABASE_URL"),
    "Set TEST_DATABASE_URL to a disposable PostgreSQL database",
)
class LoadIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.schema = "test_" + uuid4().hex
        self.admin = psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True)
        self.admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.addCleanup(self.cleanup_schema)
        self.admin.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        self.connection_patch = patch("ecommerce_pipeline.load.connect", self.connect)
        self.connection_patch.start()
        self.addCleanup(self.connection_patch.stop)
        self.clean, _ = transform(raw_tables())
        self.val_report = validate(self.clean)

    def connect(self):
        return psycopg.connect(
            os.environ["TEST_DATABASE_URL"], options=f"-c search_path={self.schema}"
        )

    def cleanup_schema(self):
        self.admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        self.admin.close()

    def test_copy_load_idempotency_views_and_sql_scripts(self):
        inserted = load(self.clean, method="copy", batch_id="batch_int_1")
        self.assertEqual(
            inserted,
            {
                "dim_customers": 2,
                "dim_products": 2,
                "dim_date": 2,
                "fact_orders": 3,
                "fact_payments": 3,
            },
        )
        # Re-run is idempotent: 0 new rows inserted
        self.assertTrue(all(count == 0 for count in load(self.clean, method="copy").values()))

        # Verify views
        self.assertEqual(
            self.admin.execute("SELECT orders, item_revenue, freight_revenue FROM monthly_sales_summary").fetchone(),
            (2, Decimal("45.50"), Decimal("18.50")),
        )
        self.assertEqual(
            self.admin.execute("SELECT SUM(payment_amount) FROM fact_payments").fetchone()[0],
            Decimal("64.00"),
        )
        self.assertEqual(
            self.admin.execute("SELECT orders, item_revenue FROM customer_order_summary").fetchone(),
            (2, Decimal("45.50")),
        )
        self.assertEqual(
            self.admin.execute("SELECT total_orders, late_orders, late_delivery_rate_pct FROM delivery_sla_summary").fetchone(),
            (2, 1, Decimal("50.00")),
        )

        # Verify lineage columns stamped
        batch_id = self.admin.execute("SELECT DISTINCT load_batch_id FROM fact_orders").fetchone()[0]
        self.assertIsNotNone(batch_id)

        # Verify quality checks persistence
        with self.connect() as conn:
            written = persist_validation_report(self.val_report, conn, load_batch_id="batch_int_1")
            conn.commit()
        self.assertEqual(
            self.admin.execute("SELECT COUNT(*) FROM quality_checks").fetchone()[0],
            written,
        )

        # Verify ALL queries in analytics_queries.sql and intermediate_analytics.sql execute cleanly
        for rel in ("sql/analytics_queries.sql", "sql/intermediate_analytics.sql"):
            with self.admin.cursor() as cursor:
                cursor.execute((PROJECT_DIR / rel).read_text())
                while cursor.nextset():
                    pass

        # Explicitly verify Fixed Query #4 (repeat category purchaser via customer_unique_id) returns 1 row!
        repeat_rows = self.admin.execute(
            """
            WITH customer_category_orders AS (
                SELECT DISTINCT c.customer_unique_id, p.category, f.order_id
                FROM fact_orders f
                JOIN dim_customers c ON c.customer_key = f.customer_key
                JOIN dim_products p ON p.product_key = f.product_key
            )
            SELECT a.customer_unique_id, a.category
            FROM customer_category_orders a
            JOIN customer_category_orders b
                ON a.customer_unique_id = b.customer_unique_id
                AND a.category = b.category
                AND a.order_id < b.order_id
            """
        ).fetchall()
        self.assertEqual(len(repeat_rows), 1)
        self.assertEqual(repeat_rows[0], (source_id(100), "books"))

    def test_scd1_dimension_upsert_updates_city_and_lineage(self):
        load(self.clean, method="copy", batch_id="batch_1")
        raw = raw_tables()
        raw["customers"].loc[0, "customer_city"] = "campinas"
        clean, _ = transform(raw)
        inserted = load(clean, method="copy", batch_id="batch_2")
        self.assertEqual(inserted["dim_customers"], 0)
        city, batch = self.admin.execute(
            "SELECT city, load_batch_id FROM dim_customers WHERE customer_id = %s",
            (source_id(1),),
        ).fetchone()
        self.assertEqual(city, "Campinas")
        self.assertEqual(batch, "batch_2")

    def test_executemany_load_matches_copy(self):
        inserted = load(self.clean, method="executemany", batch_id="batch_exec")
        self.assertEqual(inserted["fact_orders"], 3)
        self.assertEqual(inserted["fact_payments"], 3)

    def test_failed_payment_rolls_back_whole_load(self):
        self.clean["payments"].loc[0, "payment_amount"] = -1.0
        with self.assertRaises(psycopg.errors.CheckViolation):
            load(self.clean, method="copy")
        self.assertIsNone(self.admin.execute("SELECT to_regclass('fact_orders')").fetchone()[0])
        self.assertEqual(load(transform(raw_tables())[0], method="copy")["fact_orders"], 3)

    def test_empty_facts_load(self):
        raw = raw_tables()
        raw["orders"]["order_status"] = "canceled"
        clean, _ = transform(raw)
        inserted = load(clean, method="copy")
        self.assertEqual(inserted["fact_orders"], 0)
        self.assertEqual(inserted["fact_payments"], 0)
        self.assertEqual(inserted["dim_date"], 0)
