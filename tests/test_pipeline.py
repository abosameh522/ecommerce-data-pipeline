"""Comprehensive unit tests for extract, transform, quarantine, validate, quality_monitor, pipeline & fetch_data."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from fetch_data import generate_olist_csvs
from sample_data import raw_tables, source_id

from ecommerce_pipeline.extract import FILES, extract
from ecommerce_pipeline.pipeline import build_parser, main, run_pipeline
from ecommerce_pipeline.quality_monitor import QualityMonitor, persist_validation_report
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import ValidationReport, validate


class ExtractionTests(unittest.TestCase):
    def test_missing_files_list(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(FileNotFoundError, "olist_customers_dataset.csv"):
                extract(Path(directory))

    def test_csv_round_trip_preserves_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            for name, frame in raw_tables().items():
                frame.to_csv(Path(directory) / FILES[name], index=False, encoding="utf-8-sig")
            raw = extract(Path(directory))
            self.assertEqual(raw["customers"].iloc[0]["customer_id"], source_id(1))
            self.assertTrue(validate(transform(raw)[0]))

    def test_missing_column_names_source_file(self):
        raw = raw_tables()
        raw["customers"] = raw["customers"].drop(columns="customer_state")
        with tempfile.TemporaryDirectory() as directory:
            for name, frame in raw.items():
                frame.to_csv(Path(directory) / FILES[name], index=False)
            with self.assertRaisesRegex(
                ValueError, "olist_customers_dataset.csv: missing columns: customer_state"
            ):
                extract(Path(directory))


class TransformationTests(unittest.TestCase):
    def test_grains_normalization_sla_and_counts(self):
        raw = raw_tables()
        before = {name: frame.copy(deep=True) for name, frame in raw.items()}
        clean, report = transform(raw)
        self.assertTrue(validate(clean))
        self.assertEqual(len(clean["items"]), 3)
        self.assertEqual(len(clean["payments"]), 3)
        self.assertAlmostEqual(clean["items"]["total_amount"].sum(), 45.5)
        self.assertAlmostEqual(clean["items"]["freight_value"].sum(), 18.5)
        self.assertEqual(clean["customers"].iloc[0]["city"], "Sao Paulo")
        self.assertEqual(clean["customers"].iloc[0]["state"], "SP")
        self.assertEqual(clean["products"].iloc[0]["category"], "books")
        self.assertEqual(clean["payments"].iloc[0]["payment_type"], "credit_card")
        self.assertEqual(clean["payments"].iloc[0]["payment_installments"], 3)
        self.assertEqual(clean["dates"].iloc[0]["date_key"], 20180102)
        # Delivery SLA: order 10 on-time (8 days), order 11 late (15 days vs 10 est)
        orders_by_id = clean["orders"].set_index("order_id")
        self.assertEqual(orders_by_id.loc[source_id(10), "delivery_days"], 8.0)
        self.assertFalse(bool(orders_by_id.loc[source_id(10), "is_late_delivery"]))
        self.assertEqual(orders_by_id.loc[source_id(11), "delivery_days"], 15.0)
        self.assertTrue(bool(orders_by_id.loc[source_id(11), "is_late_delivery"]))
        for name, counts in report.items():
            self.assertEqual(
                counts["input"],
                sum(counts[key] for key in ("duplicates", "rejected", "excluded", "cleaned")),
            )
            pd.testing.assert_frame_equal(raw[name], before[name])
        for name in ("orders", "items", "payments"):
            self.assertEqual(report[name]["excluded"], 1)

    def test_optional_columns_default_gracefully(self):
        raw = raw_tables()
        raw["orders"] = raw["orders"].drop(
            columns=["order_delivered_customer_date", "order_estimated_delivery_date"]
        )
        raw["items"] = raw["items"].drop(columns=["seller_id", "freight_value"])
        raw["payments"] = raw["payments"].drop(columns=["payment_installments"])
        clean, _ = transform(raw)
        self.assertTrue(validate(clean))
        self.assertTrue((clean["items"]["freight_value"] == 0.0).all())
        self.assertTrue((clean["payments"]["payment_installments"] == 1).all())
        self.assertTrue(clean["orders"]["is_late_delivery"].isna().all())

    def test_exact_duplicates_removed_but_conflicting_keys_fail(self):
        raw = raw_tables()
        raw["items"] = pd.concat([raw["items"], raw["items"].iloc[[0]]], ignore_index=True)
        clean, report = transform(raw)
        self.assertTrue(validate(clean))
        self.assertEqual(report["items"]["duplicates"], 1)
        raw["items"].loc[4, "price"] = "11.50"
        with self.assertRaisesRegex(ValueError, "items: duplicate primary key"):
            validate(transform(raw)[0])

    def test_invalid_delivered_parent_rejects_children(self):
        raw = raw_tables()
        raw["orders"].loc[0, "order_purchase_timestamp"] = "not a date"
        clean, report = transform(raw)
        self.assertTrue(validate(clean))
        self.assertEqual(report["orders"]["rejected"], 1)
        self.assertEqual(report["items"]["rejected"], 2)
        self.assertEqual(report["payments"]["rejected"], 2)
        for name in ("orders", "items", "payments"):
            self.assertEqual(report[name]["excluded"], 1)

    def test_unknown_source_reference_rejected(self):
        for name, column in (
            ("orders", "customer_id"),
            ("items", "product_id"),
            ("payments", "order_id"),
        ):
            with self.subTest(name=name):
                raw = raw_tables()
                raw[name].loc[0, column] = source_id(999)
                clean, report = transform(raw)
                self.assertTrue(validate(clean))
                self.assertEqual(report[name]["rejected"], 1)

    def test_invalid_money_rejected(self):
        for name, column in (("items", "price"), ("items", "freight_value"), ("payments", "payment_value")):
            for value in ("inf", "-inf", "NaN", "-1", "-0.001", "not money", "1000000000000"):
                with self.subTest(name=name, value=value):
                    raw = raw_tables()
                    raw[name].loc[0, column] = value
                    clean, report = transform(raw)
                    self.assertTrue(validate(clean))
                    self.assertEqual(report[name]["rejected"], 1)

    def test_invalid_sequence_rejected(self):
        for name, column in (("items", "order_item_id"), ("payments", "payment_sequential")):
            for value in ("0", "-1", "1.5", "inf", str(2**31)):
                with self.subTest(name=name, value=value):
                    raw = raw_tables()
                    raw[name].loc[0, column] = value
                    clean, report = transform(raw)
                    self.assertTrue(validate(clean))
                    self.assertEqual(report[name]["rejected"], 1)

    def test_missing_city_and_translation_fallback(self):
        raw = raw_tables()
        raw["customers"].loc[0, "customer_city"] = "  "
        raw["categories"].loc[0, "product_category_name_english"] = " "
        clean, report = transform(raw)
        self.assertEqual(clean["customers"].iloc[0]["city"], "Unknown")
        self.assertEqual(clean["products"].iloc[0]["category"], "Unknown")
        self.assertEqual(report["categories"]["rejected"], 1)
        self.assertEqual(report["categories"]["cleaned"], 1)

    def test_conflicting_translation_fails_clearly(self):
        raw = raw_tables()
        raw["categories"].loc[2] = ["livros", "different translation"]
        with self.assertRaisesRegex(ValueError, "categories: duplicate primary key"):
            transform(raw)

    def test_no_delivered_orders_is_valid_empty_batch(self):
        raw = raw_tables()
        raw["orders"]["order_status"] = "canceled"
        clean, _ = transform(raw)
        self.assertTrue(validate(clean))
        for name in ("orders", "items", "payments", "dates"):
            self.assertTrue(clean[name].empty)

    def test_quarantine_parquet_exports_rejected_rows_with_reason(self):
        raw = raw_tables()
        raw["items"].loc[0, "price"] = "-50.00"
        raw["customers"].loc[1, "customer_state"] = "INVALID"
        with tempfile.TemporaryDirectory() as directory:
            q_path = Path(directory) / "rejected_rows.parquet"
            clean, report = transform(raw, quarantine_path=q_path)
            self.assertTrue(q_path.is_file())
            q_df = pd.read_parquet(q_path)
            self.assertGreaterEqual(len(q_df), 2)
            self.assertEqual(
                list(q_df.columns), ["source_table", "rejection_reason", "record_payload"]
            )
            self.assertIn("invalid_item_fields_or_price", set(q_df["rejection_reason"]))
            self.assertIn("invalid_customer_id_or_state", set(q_df["rejection_reason"]))
            self.assertTrue(validate(clean))

    def test_quarantine_parquet_empty_when_all_rows_clean(self):
        with tempfile.TemporaryDirectory() as directory:
            q_path = Path(directory) / "rejected_rows.parquet"
            transform(raw_tables(), quarantine_path=q_path)
            self.assertTrue(q_path.is_file())
            q_df = pd.read_parquet(q_path)
            self.assertTrue(q_df.empty)


class ValidationAndMonitorTests(unittest.TestCase):
    def test_single_pass_validation_returns_structured_report(self):
        clean, _ = transform(raw_tables())
        report = validate(clean)
        self.assertIsInstance(report, ValidationReport)
        self.assertTrue(report.passed)
        self.assertTrue(bool(report))
        self.assertEqual(len(report.failed_checks), 0)
        self.assertGreaterEqual(len(report.checks), 19)

    def test_non_raising_validation_collects_failures(self):
        clean, _ = transform(raw_tables())
        clean["items"].loc[0, "total_amount"] = 999.0
        clean["orders"].loc[0, "purchase_date"] = pd.NaT
        report = validate(clean, raise_on_failure=False)
        self.assertFalse(report.passed)
        self.assertFalse(bool(report))
        failed_names = {c.check_name for c in report.failed_checks}
        self.assertIn("items_amount_arithmetic", failed_names)
        self.assertIn("orders_purchase_date_valid", failed_names)

    def test_nonfinite_and_out_of_range_amounts_fail(self):
        for name, column in (
            ("items", "unit_price"),
            ("items", "total_amount"),
            ("items", "freight_value"),
            ("payments", "payment_amount"),
        ):
            for value in (float("inf"), float("nan"), -1, 10**12):
                with self.subTest(name=name, column=column, value=value):
                    clean, _ = transform(raw_tables())
                    clean[name].loc[0, column] = value
                    with self.assertRaises(ValueError):
                        validate(clean)

    def test_negative_installments_fail_validation(self):
        clean, _ = transform(raw_tables())
        clean["payments"].loc[0, "payment_installments"] = -1
        with self.assertRaisesRegex(ValueError, "non-negative PostgreSQL INTEGER"):
            validate(clean)

    def test_invalid_positive_integer_fails_validation(self):
        clean, _ = transform(raw_tables())
        clean["items"].loc[0, "quantity"] = 0
        with self.assertRaisesRegex(ValueError, "positive PostgreSQL INTEGER"):
            validate(clean)

    def test_inconsistent_item_total_fails(self):
        clean, _ = transform(raw_tables())
        clean["items"].loc[0, "total_amount"] = 99.0
        with self.assertRaisesRegex(ValueError, "total_amount does not match"):
            validate(clean)

    def test_missing_parent_fails(self):
        clean, _ = transform(raw_tables())
        clean["items"].loc[0, "product_id"] = source_id(999)
        with self.assertRaisesRegex(ValueError, "missing product_id references"):
            validate(clean)

    def test_null_key_fails(self):
        clean, _ = transform(raw_tables())
        clean["customers"].loc[0, "customer_id"] = None
        with self.assertRaisesRegex(ValueError, "null primary key"):
            validate(clean)

    def test_quality_monitor_persists_report_without_revalidating(self):
        clean, _ = transform(raw_tables())
        report = validate(clean)
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        written = persist_validation_report(report, mock_conn, load_batch_id="batch_test_1")
        self.assertEqual(written, len(report.checks))
        mock_cursor.executemany.assert_called_once()
        sql_text, payload = mock_cursor.executemany.call_args[0]
        self.assertIn("INSERT INTO quality_checks", sql_text)
        self.assertEqual(len(payload), len(report.checks))
        self.assertEqual(payload[0]["load_batch_id"], "batch_test_1")

    def test_quality_monitor_flush_noop_when_empty(self):
        mock_conn = MagicMock()
        monitor = QualityMonitor(mock_conn)
        self.assertEqual(monitor.flush(), 0)
        mock_conn.cursor.assert_not_called()


class FetchDataGeneratorTests(unittest.TestCase):
    def test_synthetic_generator_produces_multi_item_split_payments_and_sla(self):
        with tempfile.TemporaryDirectory() as directory:
            out_dir = Path(directory)
            counts = generate_olist_csvs(out_dir, n_orders=1_000, seed=7, dirty_rate=0.01)
            self.assertEqual(len(counts), 6)
            raw = extract(out_dir)
            # Multi-item baskets: order_item_id > 1 must exist
            self.assertTrue((pd.to_numeric(raw["items"]["order_item_id"]) > 1).any())
            # Split payments: payment_sequential > 1 must exist
            self.assertTrue((pd.to_numeric(raw["payments"]["payment_sequential"]) > 1).any())
            # Dirty rows injected and quarantined cleanly
            q_path = out_dir / "quarantine.parquet"
            clean, report = transform(raw, quarantine_path=q_path)
            self.assertTrue(validate(clean))
            self.assertGreater(report["orders"]["rejected"], 0)
            self.assertGreater(report["items"]["rejected"], 0)
            q_df = pd.read_parquet(q_path)
            self.assertGreater(len(q_df), 0)
            # Repeat customers exist
            self.assertGreater(
                len(clean["customers"]),
                clean["customers"]["customer_unique_id"].nunique(),
            )


class PipelineOrchestrationTests(unittest.TestCase):
    def test_build_parser_defaults_and_flags(self):
        parser = build_parser()
        args = parser.parse_args(["--load-method", "executemany", "--batch-id", "b1", "--skip-quality-log"])
        self.assertEqual(args.load_method, "executemany")
        self.assertEqual(args.batch_id, "b1")
        self.assertTrue(args.skip_quality_log)

    @patch("ecommerce_pipeline.pipeline.persist_validation_report")
    @patch("ecommerce_pipeline.pipeline.connect")
    @patch("ecommerce_pipeline.pipeline.load")
    def test_run_pipeline_end_to_end_mocked_db(self, mock_load, mock_connect, mock_persist):
        mock_load.return_value = {
            "dim_customers": 2,
            "dim_products": 2,
            "dim_date": 2,
            "fact_orders": 3,
            "fact_payments": 3,
        }
        mock_conn = MagicMock()
        mock_connect.return_value.__enter__.return_value = mock_conn

        with tempfile.TemporaryDirectory() as directory:
            raw_dir = Path(directory) / "raw"
            raw_dir.mkdir()
            for name, frame in raw_tables().items():
                frame.to_csv(raw_dir / FILES[name], index=False)
            q_path = Path(directory) / "rejected.parquet"

            result = run_pipeline(
                raw_dir=raw_dir,
                quarantine_path=q_path,
                load_method="copy",
                batch_id="batch_unit",
            )
            self.assertEqual(result["fact_orders"], 3)
            self.assertTrue(q_path.is_file())
            mock_load.assert_called_once()
            mock_persist.assert_called_once()

    @patch("ecommerce_pipeline.pipeline.run_pipeline")
    def test_cli_main_invokes_run_pipeline(self, mock_run):
        rc = main(["--load-method", "copy", "--skip-quality-log"])
        self.assertEqual(rc, 0)
        mock_run.assert_called_once()
