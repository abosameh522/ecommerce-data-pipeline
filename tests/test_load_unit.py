"""Unit tests for ecommerce_pipeline.load using mocked PostgreSQL connections."""

from __future__ import annotations

import os
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
from sample_data import raw_tables

from ecommerce_pipeline.load import (
    LOAD_ORDER,
    _copy_dataframe,
    _to_python_scalar,
    connect,
    count_partition_rows,
    fetch_existing_raw_keys,
    init_warehouse,
    load_partition,
)
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate

BATCH_DATE = "2024-06-01"


class LoadUnitTests(unittest.TestCase):
    def setUp(self):
        self.clean, _ = transform(raw_tables(), batch_date=BATCH_DATE)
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

    def test_init_warehouse_executes_sql_file(self):
        mock_cursor = MagicMock()
        init_warehouse(mock_cursor)
        mock_cursor.execute.assert_called_once()
        sql_text = mock_cursor.execute.call_args[0][0]
        self.assertIn("CREATE TABLE IF NOT EXISTS raw.sellers", sql_text)
        self.assertIn("audit.dq_audit_log", sql_text)

    def test_count_partition_rows_uses_batch_date(self):
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (12,)
        count = count_partition_rows(mock_cursor, "raw", "orders", BATCH_DATE)
        self.assertEqual(count, 12)
        self.assertEqual(mock_cursor.execute.call_args[0][1], (date(2024, 6, 1),))

    def test_fetch_existing_raw_keys_excludes_active_batch_date(self):
        mock_cursor = MagicMock()
        mock_cursor.fetchall.side_effect = [[("c1",)], [("s1",)], [("p1",)], [("o1",)]]
        keys = fetch_existing_raw_keys(mock_cursor, exclude_batch_date=BATCH_DATE)
        self.assertEqual(
            keys, {"customers": {"c1"}, "sellers": {"s1"}, "products": {"p1"}, "orders": {"o1"}}
        )
        self.assertEqual(mock_cursor.execute.call_count, 4)
        for call in mock_cursor.execute.call_args_list:
            self.assertEqual(call[0][1], (date(2024, 6, 1),))

    def test_fetch_existing_raw_keys_without_exclusion(self):
        mock_cursor = MagicMock()
        mock_cursor.fetchall.side_effect = [[], [], [], []]
        keys = fetch_existing_raw_keys(mock_cursor)
        self.assertEqual(
            keys, {"customers": set(), "sellers": set(), "products": set(), "orders": set()}
        )

    def test_copy_dataframe_streams_decimal_and_null_chunks(self):
        mock_cursor = MagicMock()
        mock_copy = MagicMock()
        mock_cursor.copy.return_value.__enter__.return_value = mock_copy
        df = pd.DataFrame({"a": [1, 2, 3], "amt": [Decimal("10.50"), Decimal("0.30"), None]})
        _copy_dataframe(mock_cursor, "stg_test", ["a", "amt"], df, chunk_size=2)
        mock_cursor.copy.assert_called_once()
        self.assertEqual(mock_copy.write.call_count, 2)
        self.assertIn("10.50", mock_copy.write.call_args_list[0][0][0])
        self.assertIn("\\N", mock_copy.write.call_args_list[1][0][0])

    def test_copy_dataframe_skips_empty_frame(self):
        mock_cursor = MagicMock()
        _copy_dataframe(mock_cursor, "stg_test", ["a"], pd.DataFrame(columns=["a"]))
        mock_cursor.copy.assert_not_called()

    def test_to_python_scalar_preserves_decimal(self):
        self.assertIsNone(_to_python_scalar(pd.NA))
        self.assertIsNone(_to_python_scalar(float("nan")))
        self.assertEqual(_to_python_scalar(Decimal("12.34")), Decimal("12.34"))
        self.assertEqual(_to_python_scalar(np.int64(7)), 7)
        self.assertEqual(_to_python_scalar(pd.Timestamp("2024-06-01")).year, 2024)

    def test_unsupported_load_method_raises(self):
        with self.assertRaisesRegex(ValueError, "Unsupported load method"):
            load_partition(self.clean, BATCH_DATE, method="invalid")

    @patch("ecommerce_pipeline.load.connect")
    def test_load_partition_copy_deletes_and_copies_all_7_tables(self, mock_connect):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        counts = load_partition(self.clean, BATCH_DATE, method="copy", batch_id="b1")
        self.assertEqual(len(counts), len(LOAD_ORDER))
        self.assertEqual(mock_cursor.copy.call_count, 7)
        executed = [str(c[0][0]) for c in mock_cursor.execute.call_args_list]
        self.assertTrue(any("DELETE FROM" in q for q in executed))
        self.assertTrue(any("CREATE TEMP TABLE" in q and "ON COMMIT DROP" in q for q in executed))
        self.assertTrue(any("INSERT INTO" in q for q in executed))

    @patch("ecommerce_pipeline.load.connect")
    def test_load_partition_executemany_loads_all_7_tables(self, mock_connect):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        counts = load_partition(self.clean, BATCH_DATE, method="executemany", batch_id="b2")
        self.assertEqual(len(counts), 7)
        self.assertEqual(mock_cursor.executemany.call_count, 7)

    def test_load_partition_handles_empty_dataframes(self):
        empty_clean = {name: frame.iloc[0:0].copy() for name, frame in self.clean.items()}
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        counts = load_partition(empty_clean, BATCH_DATE, method="copy", connection=mock_conn)
        self.assertEqual(mock_cursor.copy.call_count, 0)
        self.assertTrue(all(v == 0 for v in counts.values()))
        # Still deletes the target batch_date across all 7 tables
        self.assertEqual(mock_cursor.execute.call_count, 7)
