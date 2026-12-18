"""Unit tests for ecommerce_pipeline.load using mocked PostgreSQL connections."""

from __future__ import annotations

import os
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
from sample_data import raw_tables

from ecommerce_pipeline.load import (
    _copy_dataframe,
    _prepare_fact_orders,
    _prepare_fact_payments,
    _to_python_scalar,
    connect,
    count_rows,
    load,
)
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate


class LoadUnitTests(unittest.TestCase):
    """Test load.py COPY staging and executemany paths with mocked psycopg connections."""

    def setUp(self):
        self.clean, _ = transform(raw_tables())
        validate(self.clean)

    @patch("ecommerce_pipeline.load.psycopg.connect")
    def test_connect_uses_database_url_when_set(self, mock_pg_connect):
        with patch.dict(os.environ, {"DATABASE_URL": "postgresql://u:p@host:5432/db"}, clear=False):
            connect()
        mock_pg_connect.assert_called_once_with("postgresql://u:p@host:5432/db", connect_timeout=10)

    @patch("ecommerce_pipeline.load.psycopg.connect")
    def test_connect_uses_db_env_vars(self, mock_pg_connect):
        env = {
            "DB_HOST": "127.0.0.1",
            "DB_PORT": "5433",
            "DB_NAME": "wh",
            "DB_USER": "etl",
            "DB_PASSWORD": "secret",
        }
        with patch.dict(os.environ, env, clear=False):
            os.environ.pop("DATABASE_URL", None)
            connect()
        mock_pg_connect.assert_called_once_with(
            host="127.0.0.1",
            port="5433",
            dbname="wh",
            user="etl",
            password="secret",
            connect_timeout=10,
        )

    def test_count_rows_executes_select(self):
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (42,)
        result = count_rows(mock_cursor, "dim_customers")
        self.assertEqual(result, 42)
        mock_cursor.execute.assert_called_once()
        self.assertIn("SELECT COUNT(*) FROM", str(mock_cursor.execute.call_args[0][0]))

    def test_copy_dataframe_streams_csv_chunks(self):
        mock_cursor = MagicMock()
        mock_copy = MagicMock()
        mock_cursor.copy.return_value.__enter__.return_value = mock_copy

        df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", None, "z"]})
        _copy_dataframe(mock_cursor, "stg_test", ["a", "b"], df, chunk_size=2)
        mock_cursor.copy.assert_called_once()
        self.assertEqual(mock_copy.write.call_count, 2)
        first_chunk = mock_copy.write.call_args_list[0][0][0]
        self.assertIn("\\N", first_chunk)

    def test_copy_dataframe_skips_empty_frame(self):
        mock_cursor = MagicMock()
        _copy_dataframe(mock_cursor, "stg_test", ["a"], pd.DataFrame(columns=["a"]))
        mock_cursor.copy.assert_not_called()

    def test_to_python_scalar_handles_na_and_numpy(self):
        self.assertIsNone(_to_python_scalar(pd.NA))
        self.assertIsNone(_to_python_scalar(float("nan")))
        self.assertEqual(_to_python_scalar(np.int64(7)), 7)
        self.assertEqual(_to_python_scalar("abc"), "abc")

    def test_unsupported_load_method_raises(self):
        with self.assertRaisesRegex(ValueError, "Unsupported load method"):
            load(self.clean, method="bulk_invalid")

    @patch("ecommerce_pipeline.load.connect")
    def test_load_copy_uses_temp_staging_and_upsert(self, mock_connect):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (0,)
        mock_cursor.fetchall.side_effect = [
            [(cid, idx + 1) for idx, cid in enumerate(self.clean["customers"]["customer_id"])],
            [(pid, idx + 1) for idx, pid in enumerate(self.clean["products"]["product_id"])],
        ]
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        result = load(self.clean, method="copy", batch_id="batch_copy_1")
        self.assertEqual(
            set(result.keys()),
            {"dim_customers", "dim_products", "dim_date", "fact_orders", "fact_payments"},
        )
        # 5 COPY streams (3 dims + 2 facts)
        self.assertEqual(mock_cursor.copy.call_count, 5)
        executed_sql = " ".join(str(c[0][0]) for c in mock_cursor.execute.call_args_list)
        self.assertIn("CREATE TEMP TABLE stg_dim_customers", executed_sql)
        self.assertIn("CREATE TEMP TABLE stg_fact_orders", executed_sql)
        self.assertIn("ON CONFLICT (customer_id) DO UPDATE", executed_sql)
        self.assertIn("ON CONFLICT (order_id, order_item_id) DO UPDATE", executed_sql)
        self.assertIn("ON CONFLICT (order_id, payment_sequential) DO UPDATE", executed_sql)

    @patch("ecommerce_pipeline.load.connect")
    def test_load_executemany_uses_upsert_on_all_tables(self, mock_connect):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (0,)
        mock_cursor.fetchall.side_effect = [
            [(cid, idx + 1) for idx, cid in enumerate(self.clean["customers"]["customer_id"])],
            [(pid, idx + 1) for idx, pid in enumerate(self.clean["products"]["product_id"])],
        ]
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        load(self.clean, method="executemany", batch_id="batch_exec_1")
        insert_calls = list(mock_cursor.executemany.call_args_list)
        self.assertEqual(len(insert_calls), 5)
        for call in insert_calls:
            self.assertIn("ON CONFLICT", call[0][0])
            self.assertIn("DO UPDATE", call[0][0])

    @patch("ecommerce_pipeline.load.connect")
    def test_load_returns_inserted_counts(self, mock_connect):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        call_count = [0]

        def fetchone_side_effect():
            call_count[0] += 1
            return (0,) if call_count[0] % 2 == 1 else (5,)

        mock_cursor.fetchone.side_effect = fetchone_side_effect
        mock_cursor.fetchall.side_effect = [
            [(cid, idx + 1) for idx, cid in enumerate(self.clean["customers"]["customer_id"])],
            [(pid, idx + 1) for idx, pid in enumerate(self.clean["products"]["product_id"])],
        ]
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        result = load(self.clean, method="copy")
        for count in result.values():
            self.assertEqual(count, 5)

    @patch("ecommerce_pipeline.load.connect")
    def test_load_handles_empty_dataframes(self, mock_connect):
        empty_clean = {
            "customers": pd.DataFrame(
                columns=["customer_id", "customer_unique_id", "city", "state"]
            ),
            "products": pd.DataFrame(columns=["product_id", "category"]),
            "dates": pd.DataFrame(columns=["date_key", "full_date", "year", "month", "day"]),
            "orders": pd.DataFrame(columns=["order_id", "customer_id", "date_key"]),
            "items": pd.DataFrame(
                columns=[
                    "order_id",
                    "order_item_id",
                    "product_id",
                    "quantity",
                    "unit_price",
                    "total_amount",
                ]
            ),
            "payments": pd.DataFrame(
                columns=["order_id", "payment_sequential", "payment_type", "payment_amount"]
            ),
        }
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (0,)
        mock_cursor.fetchall.return_value = []
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        result = load(empty_clean, method="copy")
        self.assertEqual(mock_cursor.copy.call_count, 0)
        for count in result.values():
            self.assertEqual(count, 0)

    def test_prepare_fact_helpers_handle_empty_and_minimal_columns(self):
        empty_orders = _prepare_fact_orders(
            {"items": pd.DataFrame(), "orders": pd.DataFrame()}, {}, {}
        )
        empty_payments = _prepare_fact_payments(
            {"payments": pd.DataFrame(), "orders": pd.DataFrame()}, {}
        )
        self.assertTrue(empty_orders.empty)
        self.assertTrue(empty_payments.empty)

    @patch("ecommerce_pipeline.load.connect")
    def test_load_connection_failure_propagates(self, mock_connect):
        mock_connect.side_effect = RuntimeError("connection failed")
        with self.assertRaisesRegex(RuntimeError, "connection failed"):
            load(self.clean)


if __name__ == "__main__":
    unittest.main()
