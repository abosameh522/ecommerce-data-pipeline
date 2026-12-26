"""PostgreSQL 16 integration tests for partition-keyed raw loading, quarantine, and DQ audit."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pandas as pd
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from sample_data import raw_tables, source_id

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from fetch_data import generate_e2e_fixture

from ecommerce_pipeline.load import count_partition_rows, init_warehouse, load_partition
from ecommerce_pipeline.pipeline import ingest_partition
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate


@unittest.skipUnless(
    os.getenv("TEST_DATABASE_URL"),
    "Set TEST_DATABASE_URL to a disposable PostgreSQL 16 instance",
)
class RawWarehouseIntegrationTests(unittest.TestCase):
    def setUp(self):
        base_url = os.environ["TEST_DATABASE_URL"]
        self.db_name = f"test_olist_{uuid4().hex[:12]}"
        self.admin = psycopg.connect(base_url, autocommit=True)
        self.admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(self.db_name)))
        self.addCleanup(self.drop_test_db)

        info = conninfo_to_dict(base_url)
        info["dbname"] = self.db_name
        self.test_url = make_conninfo(**info)

        with psycopg.connect(self.test_url) as conn:
            with conn.cursor() as cur:
                init_warehouse(cur)
            conn.commit()

    def drop_test_db(self):
        self.admin.execute(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = %s AND pid <> pg_backend_pid()
            """,
            (self.db_name,),
        )
        self.admin.execute(
            sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(self.db_name))
        )
        self.admin.close()

    def test_init_warehouse_schemas_and_numeric_18_2_columns(self):
        with psycopg.connect(self.test_url) as conn:
            schemas = {
                row[0]
                for row in conn.execute(
                    "SELECT schema_name FROM information_schema.schemata"
                ).fetchall()
            }
            for expected in ("raw", "audit", "staging", "intermediate", "snapshots", "marts"):
                self.assertIn(expected, schemas)

            money_cols = conn.execute(
                """
                SELECT table_name, column_name, data_type, numeric_precision, numeric_scale
                FROM information_schema.columns
                WHERE table_schema = 'raw'
                  AND column_name IN ('price', 'freight_value', 'payment_value')
                ORDER BY table_name, column_name
                """
            ).fetchall()
            self.assertEqual(
                money_cols,
                [
                    ("order_items", "freight_value", "numeric", 18, 2),
                    ("order_items", "price", "numeric", 18, 2),
                    ("order_payments", "payment_value", "numeric", 18, 2),
                ],
            )

    def test_day1_day2_and_repeated_day1_backfill_idempotency(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture_dir = Path(directory) / "landing"
            q_dir = Path(directory) / "quarantine"
            manifest = generate_e2e_fixture(fixture_dir, orders_per_month=10)
            day1 = manifest["day1_date"]
            day2 = manifest["day2_date"]

            with psycopg.connect(self.test_url) as conn:
                res1 = ingest_partition(
                    day1,
                    landing_dir=fixture_dir,
                    quarantine_dir=q_dir,
                    batch_id="run_day1_a",
                    connection=conn,
                )
                conn.commit()
            self.assertEqual(res1["quarantined_rows"], 0)
            self.assertEqual(res1["loaded_counts"]["raw.orders"], 60)

            with psycopg.connect(self.test_url) as conn:
                res2 = ingest_partition(
                    day2,
                    landing_dir=fixture_dir,
                    quarantine_dir=q_dir,
                    batch_id="run_day2",
                    connection=conn,
                )
                conn.commit()
            self.assertEqual(res2["quarantined_rows"], manifest["expected_day2_quarantine_total"])
            q_df = pd.read_parquet(res2["quarantine_path"])
            self.assertEqual(
                q_df["rejection_reason"].value_counts().to_dict(),
                manifest["expected_day2_quarantine_reasons"],
            )

            with psycopg.connect(self.test_url) as conn:
                snapshot_day2_orders = conn.execute(
                    "SELECT order_id, order_status FROM raw.orders WHERE batch_date = %s ORDER BY order_id",
                    (day2,),
                ).fetchall()
                audit_count_before = conn.execute(
                    "SELECT COUNT(*) FROM audit.dq_audit_log"
                ).fetchone()[0]

            # Re-run Day 1 backfill twice
            for run_idx in range(2):
                with psycopg.connect(self.test_url) as conn:
                    ingest_partition(
                        day1,
                        landing_dir=fixture_dir,
                        quarantine_dir=q_dir,
                        batch_id=f"run_day1_backfill_{run_idx}",
                        connection=conn,
                    )
                    conn.commit()

            with psycopg.connect(self.test_url) as conn:
                # Day 2 rows untouched
                snapshot_day2_after = conn.execute(
                    "SELECT order_id, order_status FROM raw.orders WHERE batch_date = %s ORDER BY order_id",
                    (day2,),
                ).fetchall()
                self.assertEqual(snapshot_day2_after, snapshot_day2_orders)

                # Zero duplicate PKs and exact Day 1 order count preserved
                self.assertEqual(
                    count_partition_rows(conn.cursor(), "raw", "orders", day1),
                    60,
                )
                # Audit log upserted in place (no duplicate rows on backfill)
                audit_count_after = conn.execute(
                    "SELECT COUNT(*) FROM audit.dq_audit_log"
                ).fetchone()[0]
                self.assertEqual(audit_count_after, audit_count_before)
                # Latest batch_id stamped on Day 1 audit log
                latest_batches = {
                    r[0]
                    for r in conn.execute(
                        "SELECT DISTINCT load_batch_id FROM audit.dq_audit_log WHERE batch_date = %s",
                        (day1,),
                    ).fetchall()
                }
                self.assertEqual(latest_batches, {"run_day1_backfill_1"})

                # Confirm late status update orders coexist with original Day 1 slice
                shipped_oid = manifest["late_shipped_to_delivered"][0]
                statuses_by_date = conn.execute(
                    "SELECT batch_date::text, order_status FROM raw.orders WHERE order_id = %s ORDER BY batch_date",
                    (shipped_oid,),
                ).fetchall()
                self.assertEqual(statuses_by_date, [(day1, "shipped"), (day2, "delivered")])

    def test_exact_decimal_round_trip_and_executemany_parity(self):
        raw = raw_tables()
        raw["order_items"].loc[0, "price"] = "999999999999.99"
        raw["order_items"].loc[0, "freight_value"] = "0.01"
        raw["order_payments"].loc[0, "payment_value"] = "1000000000022.50"
        clean, _ = transform(raw, batch_date="2024-06-01")
        validate(clean)

        with psycopg.connect(self.test_url) as conn:
            load_partition(clean, "2024-06-01", method="copy", batch_id="c1", connection=conn)
            load_partition(
                clean, "2024-06-02", method="executemany", batch_id="e1", connection=conn
            )
            conn.commit()

            copy_val = conn.execute(
                "SELECT price, freight_value FROM raw.order_items WHERE batch_date = '2024-06-01' AND order_id = %s AND order_item_id = 1",
                (source_id(10),),
            ).fetchone()
            exec_val = conn.execute(
                "SELECT price, freight_value FROM raw.order_items WHERE batch_date = '2024-06-02' AND order_id = %s AND order_item_id = 1",
                (source_id(10),),
            ).fetchone()
            self.assertEqual(copy_val, (Decimal("999999999999.99"), Decimal("0.01")))
            self.assertEqual(exec_val, copy_val)

    def test_check_violation_rolls_back_and_lifecycle_constraint_enforced(self):
        clean, _ = transform(raw_tables(), batch_date="2024-06-01")
        with psycopg.connect(self.test_url) as conn:
            load_partition(clean, "2024-06-01", method="copy", batch_id="ok", connection=conn)
            conn.commit()

        bad_clean, _ = transform(raw_tables(), batch_date="2024-06-01")
        bad_clean["order_payments"].loc[0, "payment_value"] = Decimal("-1.00")
        with self.assertRaises(psycopg.errors.CheckViolation):
            with psycopg.connect(self.test_url) as conn:
                load_partition(
                    bad_clean, "2024-06-01", method="copy", batch_id="bad", connection=conn
                )
                conn.commit()

        # Prior good partition remains intact
        with psycopg.connect(self.test_url) as conn:
            self.assertEqual(count_partition_rows(conn.cursor(), "raw", "orders", "2024-06-01"), 3)
            with self.assertRaises(psycopg.errors.CheckViolation):
                conn.execute(
                    """
                    INSERT INTO raw.orders (
                        order_id, customer_id, order_status,
                        order_purchase_timestamp, order_delivered_customer_date,
                        batch_date, load_batch_id
                    )
                    VALUES (%s, %s, 'delivered', '2024-06-10 10:00:00', '2024-06-01 10:00:00', '2024-06-10', 'chk')
                    """,
                    (source_id(777), source_id(1)),
                )
