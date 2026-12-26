"""Unit tests for contracts, quarantine, extract, transform, validate, audit, pipeline & fetch_data."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from fetch_data import generate_e2e_fixture, generate_olist_csvs, slice_daily_landing
from sample_data import raw_tables, source_id

from ecommerce_pipeline.contracts import (
    REASON_INVALID_CUSTOMER,
    REASON_INVALID_ITEM,
    REASON_INVALID_ORDER,
    REASON_INVALID_PAYMENT,
    REASON_INVALID_PRODUCT,
    REASON_INVALID_SELLER,
    REASON_INVERTED_TIMESTAMPS,
    REASON_MISSING_CATEGORY,
    REASON_ORPHAN_CUSTOMER,
    REASON_ORPHAN_ITEM_REF,
    REASON_ORPHAN_PAYMENT_ORDER,
    REASON_PAYMENT_MISMATCH,
    ValidationReport,
    is_valid_decimal_money,
    normalize_batch_date,
    parse_decimal_money,
    parse_int_in_range,
    parse_optional_non_negative_int,
)
from ecommerce_pipeline.extract import FILES, extract
from ecommerce_pipeline.pipeline import build_parser, ingest_partition, main
from ecommerce_pipeline.quality_monitor import QualityMonitor, persist_validation_report
from ecommerce_pipeline.quarantine import partition_quarantine_path
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate

BATCH_DATE = "2024-06-01"


class ContractsTests(unittest.TestCase):
    def test_normalize_batch_date_accepts_date_datetime_and_iso_str(self):
        self.assertEqual(normalize_batch_date("2024-06-01"), date(2024, 6, 1))
        self.assertEqual(normalize_batch_date(date(2024, 6, 1)), date(2024, 6, 1))
        self.assertEqual(
            normalize_batch_date(pd.Timestamp("2024-06-01 12:00:00")), date(2024, 6, 1)
        )
        with self.assertRaises(ValueError):
            normalize_batch_date("06-01-2024")
        with self.assertRaises(ValueError):
            normalize_batch_date(20240601)  # type: ignore[arg-type]

    def test_parse_decimal_money_rounds_half_up_and_rejects_floats(self):
        self.assertEqual(parse_decimal_money("10.505"), Decimal("10.51"))
        self.assertEqual(parse_decimal_money("0"), Decimal("0.00"))
        self.assertEqual(parse_decimal_money(42), Decimal("42.00"))
        self.assertEqual(parse_decimal_money(Decimal("99.9")), Decimal("99.90"))
        for bad in (
            None,
            True,
            10.5,  # raw Python float must be rejected
            "",
            "   ",
            "NaN",
            "inf",
            "-0.01",
            "not-money",
            "10000000000000000",  # 10^16 overflow
            "1e10000000",
        ):
            with self.subTest(value=bad):
                self.assertIsNone(parse_decimal_money(bad))

    def test_is_valid_decimal_money(self):
        self.assertTrue(is_valid_decimal_money(Decimal("12.34")))
        self.assertFalse(is_valid_decimal_money(12.34))
        self.assertFalse(is_valid_decimal_money(Decimal("12.345")))
        self.assertFalse(is_valid_decimal_money(Decimal("-1.00")))
        self.assertFalse(is_valid_decimal_money(Decimal("NaN")))

    def test_integer_parsers(self):
        self.assertEqual(parse_int_in_range("5", minimum=1), 5)
        self.assertEqual(parse_int_in_range(0, minimum=0), 0)
        for bad in (True, 1.5, "", "abc", "-1", str(2**31), None):
            self.assertIsNone(parse_int_in_range(bad, minimum=0))
        self.assertEqual(parse_optional_non_negative_int(""), (True, None))
        self.assertEqual(parse_optional_non_negative_int("42"), (True, 42))
        self.assertEqual(parse_optional_non_negative_int("-3"), (False, None))


class ExtractionTests(unittest.TestCase):
    def test_missing_files_lists_sellers_and_others(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(FileNotFoundError, "olist_sellers_dataset.csv"):
                extract(Path(directory))

    def test_csv_round_trip_preserves_7_tables_and_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            for name, frame in raw_tables().items():
                frame.to_csv(Path(directory) / FILES[name], index=False, encoding="utf-8-sig")
            raw = extract(Path(directory))
            self.assertEqual(set(raw.keys()), set(FILES.keys()))
            self.assertEqual(raw["customers"].iloc[0]["customer_id"], source_id(1))
            self.assertEqual(raw["sellers"].iloc[0]["seller_id"], source_id(50))
            clean, _ = transform(raw, batch_date=BATCH_DATE)
            self.assertTrue(validate(clean))

    def test_missing_lifecycle_column_raises(self):
        raw = raw_tables()
        raw["orders"] = raw["orders"].drop(columns="order_approved_at")
        with tempfile.TemporaryDirectory() as directory:
            for name, frame in raw.items():
                frame.to_csv(Path(directory) / FILES[name], index=False)
            with self.assertRaisesRegex(
                ValueError, "olist_orders_dataset.csv: missing columns: order_approved_at"
            ):
                extract(Path(directory))


class TransformationTests(unittest.TestCase):
    def test_retains_all_order_statuses_and_uses_exact_decimals(self):
        raw = raw_tables()
        before = {name: frame.copy(deep=True) for name, frame in raw.items()}
        clean, report = transform(raw, batch_date=BATCH_DATE)
        self.assertTrue(validate(clean))

        # All 3 statuses (delivered, shipped, canceled) retained
        self.assertEqual(len(clean["orders"]), 3)
        self.assertEqual(set(clean["orders"]["order_status"]), {"delivered", "shipped", "canceled"})
        self.assertEqual(len(clean["order_items"]), 4)
        self.assertEqual(len(clean["order_payments"]), 4)

        # Strict Decimal objects, zero float leakage
        for col in ("price", "freight_value"):
            self.assertTrue(all(isinstance(v, Decimal) for v in clean["order_items"][col]))
        self.assertTrue(
            all(isinstance(v, Decimal) for v in clean["order_payments"]["payment_value"])
        )
        self.assertEqual(sum(clean["order_items"]["price"], Decimal("0.00")), Decimal("50.50"))
        self.assertEqual(
            sum(clean["order_items"]["freight_value"], Decimal("0.00")), Decimal("20.50")
        )
        self.assertEqual(
            sum(clean["order_payments"]["payment_value"], Decimal("0.00")), Decimal("71.00")
        )

        # Normalization checks
        self.assertEqual(clean["customers"].iloc[0]["customer_city"], "Sao Paulo")
        self.assertEqual(clean["customers"].iloc[0]["customer_state"], "SP")
        self.assertEqual(clean["sellers"].iloc[0]["seller_city"], "Rio De Janeiro")
        self.assertEqual(clean["sellers"].iloc[0]["seller_state"], "RJ")
        self.assertEqual(clean["products"].iloc[0]["product_name_length"], 25)
        self.assertEqual(clean["products"].iloc[0]["product_description_length"], 180)
        self.assertEqual(clean["order_payments"].iloc[0]["payment_type"], "credit_card")

        # Accounting invariant and input immutability
        for name, counts in report.items():
            self.assertEqual(
                counts["input"],
                sum(counts[key] for key in ("duplicates", "rejected", "excluded", "cleaned")),
            )
            self.assertEqual(counts["excluded"], 0)
            pd.testing.assert_frame_equal(raw[name], before[name])

    def test_optional_columns_missing_default_gracefully(self):
        raw = raw_tables()
        raw["customers"] = raw["customers"].drop(columns=["customer_zip_code_prefix"])
        raw["sellers"] = raw["sellers"].drop(columns=["seller_zip_code_prefix"])
        raw["products"] = raw["products"].drop(columns=["product_name_lenght", "product_width_cm"])
        raw["orders"] = raw["orders"].drop(columns=["order_approved_at"])
        raw["order_items"] = raw["order_items"].drop(columns=["shipping_limit_date"])
        clean, _ = transform(raw, batch_date=BATCH_DATE)
        self.assertTrue(validate(clean))
        self.assertTrue(clean["products"]["product_name_length"].isna().all())

    def test_decimal_precision_avoids_binary_float_drift(self):
        raw = raw_tables()
        raw["order_items"].loc[0, "price"] = "0.10"
        raw["order_items"].loc[0, "freight_value"] = "0.20"
        raw["order_items"].loc[1, "price"] = "0.00"
        raw["order_items"].loc[1, "freight_value"] = "0.00"
        raw["order_payments"].loc[0, "payment_value"] = "0.30"
        raw["order_payments"].loc[1, "payment_value"] = "0.00"
        clean, _ = transform(raw, batch_date=BATCH_DATE)
        self.assertTrue(validate(clean))
        total = (
            clean["order_items"].iloc[0]["price"] + clean["order_items"].iloc[0]["freight_value"]
        )
        self.assertEqual(total, Decimal("0.30"))

    def test_quarantine_partition_path_and_all_reason_codes(self):
        raw = raw_tables()
        # Corrupt customer, seller, category, product
        raw["customers"].loc[1, "customer_state"] = "BAD"
        raw["sellers"].loc[1, "seller_state"] = "99"
        raw["categories"].loc[1, "product_category_name_english"] = " "
        raw["products"].loc[1, "product_weight_g"] = "-5"
        # Inverted timestamp on order 10
        raw["orders"].loc[0, "order_delivered_customer_date"] = "2024-05-30 10:00:00"
        # Unparseable timestamp on order 12
        raw["orders"].loc[2, "order_approved_at"] = "not-a-timestamp"
        # Invalid item & orphan payment
        raw["order_items"].loc[3, "price"] = "-10.00"
        raw["order_payments"].loc[3, "payment_value"] = "inf"

        with tempfile.TemporaryDirectory() as directory:
            q_path = partition_quarantine_path(Path(directory), BATCH_DATE)
            self.assertEqual(q_path.parent.name, "batch_date=2024-06-01")
            self.assertEqual(q_path.name, "rejected_rows.parquet")
            clean, report = transform(raw, batch_date=BATCH_DATE, quarantine_path=q_path)
            self.assertTrue(validate(clean))

            q_df = pd.read_parquet(q_path)
            self.assertEqual(
                list(q_df.columns),
                ["batch_date", "source_table", "rejection_reason", "record_payload"],
            )
            self.assertTrue((q_df["batch_date"] == BATCH_DATE).all())
            reasons = set(q_df["rejection_reason"])
            for expected in (
                REASON_INVALID_CUSTOMER,
                REASON_INVALID_SELLER,
                REASON_MISSING_CATEGORY,
                REASON_INVALID_PRODUCT,
                REASON_INVERTED_TIMESTAMPS,
                REASON_INVALID_ORDER,
                REASON_INVALID_ITEM,
                REASON_INVALID_PAYMENT,
                REASON_ORPHAN_CUSTOMER,
                REASON_ORPHAN_ITEM_REF,
                REASON_ORPHAN_PAYMENT_ORDER,
            ):
                self.assertIn(expected, reasons)
            self.assertEqual(report["orders"]["cleaned"], 0)

    def test_payment_mismatch_quarantines_order_items_and_payments_atomically(self):
        raw = raw_tables()
        # Order 10 gross = 43.00; change payment seq 1 from 38.00 to 20.00 (diff 18.00 > 0.05)
        raw["order_payments"].loc[0, "payment_value"] = "20.00"
        with tempfile.TemporaryDirectory() as directory:
            q_path = partition_quarantine_path(Path(directory), BATCH_DATE)
            clean, report = transform(raw, batch_date=BATCH_DATE, quarantine_path=q_path)
            self.assertTrue(validate(clean))
            self.assertNotIn(source_id(10), set(clean["orders"]["order_id"]))
            self.assertNotIn(source_id(10), set(clean["order_items"]["order_id"]))
            self.assertNotIn(source_id(10), set(clean["order_payments"]["order_id"]))
            self.assertEqual(report["orders"]["rejected"], 1)
            self.assertEqual(report["order_items"]["rejected"], 2)
            self.assertEqual(report["order_payments"]["rejected"], 2)
            q_df = pd.read_parquet(q_path)
            self.assertEqual(int((q_df["rejection_reason"] == REASON_PAYMENT_MISMATCH).sum()), 5)

    def test_cross_batch_existing_keys_allow_late_order_update_without_children(self):
        raw = raw_tables()
        # Day 2 sends only an updated order referencing existing Day 1 customer_id
        day2_raw = {
            name: frame.iloc[0:0].copy() if name != "orders" else frame.iloc[[1]].copy()
            for name, frame in raw.items()
        }
        day2_raw["orders"].loc[:, "order_status"] = "delivered"
        day2_raw["orders"].loc[:, "order_delivered_customer_date"] = "2024-06-03 10:00:00"
        existing = {"customers": {source_id(2)}}
        clean, report = transform(day2_raw, batch_date="2024-06-02", existing_keys=existing)
        self.assertTrue(validate(clean, existing_keys=existing))
        self.assertEqual(report["orders"]["cleaned"], 1)
        self.assertEqual(report["orders"]["rejected"], 0)
        self.assertEqual(clean["orders"].iloc[0]["order_status"], "delivered")

    def test_empty_clean_quarantine_writes_typed_empty_parquet(self):
        with tempfile.TemporaryDirectory() as directory:
            q_path = partition_quarantine_path(Path(directory), BATCH_DATE)
            transform(raw_tables(), batch_date=BATCH_DATE, quarantine_path=q_path)
            self.assertTrue(q_path.is_file())
            q_df = pd.read_parquet(q_path)
            self.assertTrue(q_df.empty)
            self.assertEqual(
                list(q_df.columns),
                ["batch_date", "source_table", "rejection_reason", "record_payload"],
            )

    def test_exact_duplicates_dropped_and_conflicting_keys_fail_validation(self):
        raw = raw_tables()
        raw["order_items"] = pd.concat(
            [raw["order_items"], raw["order_items"].iloc[[0]]], ignore_index=True
        )
        clean, report = transform(raw, batch_date=BATCH_DATE)
        self.assertTrue(validate(clean))
        self.assertEqual(report["order_items"]["duplicates"], 1)
        raw["order_items"].loc[4, "price"] = "11.50"
        with self.assertRaisesRegex(ValueError, "order_items: duplicate primary key"):
            validate(transform(raw, batch_date=BATCH_DATE)[0])


class ValidationAndAuditTests(unittest.TestCase):
    def test_single_pass_validation_passes_all_checks(self):
        clean, _ = transform(raw_tables(), batch_date=BATCH_DATE)
        report = validate(clean)
        self.assertIsInstance(report, ValidationReport)
        self.assertTrue(report.passed)
        self.assertTrue(bool(report))
        self.assertEqual(len(report.failed_checks), 0)
        self.assertEqual(len(report.checks), 22)

    def test_float_leakage_rejected_by_validate(self):
        clean, _ = transform(raw_tables(), batch_date=BATCH_DATE)
        clean["order_items"].loc[0, "price"] = 10.50
        with self.assertRaisesRegex(ValueError, "Decimal"):
            validate(clean)

    def test_non_raising_validation_collects_failures(self):
        clean, _ = transform(raw_tables(), batch_date=BATCH_DATE)
        clean["orders"].loc[0, "order_status"] = "bogus"
        clean["orders"].loc[1, "order_purchase_timestamp"] = pd.NaT
        clean["orders"].loc[0, "order_delivered_customer_date"] = pd.Timestamp("2024-05-01")
        clean["order_items"].loc[0, "order_item_id"] = 0
        clean["order_items"].loc[0, "product_id"] = source_id(999)
        clean["order_payments"].loc[0, "payment_value"] = Decimal("999.00")
        report = validate(clean, raise_on_failure=False)
        self.assertFalse(report.passed)
        self.assertFalse(bool(report))
        failed = {c.check_name for c in report.failed_checks}
        self.assertIn("orders_valid_status", failed)
        self.assertIn("orders_purchase_timestamp_not_null", failed)
        self.assertIn("orders_lifecycle_timestamps", failed)
        self.assertIn("order_item_id_int", failed)
        self.assertIn("order_items_product_fk", failed)
        self.assertIn("payment_order_reconciliation", failed)

    def test_quality_monitor_upserts_into_audit_dq_audit_log(self):
        clean, tx_report = transform(raw_tables(), batch_date=BATCH_DATE)
        val_report = validate(clean)
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        written = persist_validation_report(
            val_report,
            mock_conn,
            batch_date=BATCH_DATE,
            load_batch_id="batch_1",
            transform_report=tx_report,
        )
        self.assertEqual(written, len(val_report.checks) + len(tx_report))
        sql_text, payload = mock_cursor.executemany.call_args[0]
        self.assertIn("INSERT INTO audit.dq_audit_log", sql_text)
        self.assertIn("ON CONFLICT (batch_date, check_name, source_table) DO UPDATE", sql_text)
        self.assertEqual(payload[0]["batch_date"], date(2024, 6, 1))
        self.assertEqual(payload[0]["load_batch_id"], "batch_1")

    def test_quality_monitor_flush_noop_when_empty(self):
        mock_conn = MagicMock()
        monitor = QualityMonitor(mock_conn, batch_date=BATCH_DATE, load_batch_id="b0")
        self.assertEqual(monitor.flush(), 0)
        mock_conn.cursor.assert_not_called()


class FetchDataTests(unittest.TestCase):
    def test_synthetic_generator_7_tables_and_daily_slicer(self):
        with tempfile.TemporaryDirectory() as directory:
            raw_dir = Path(directory) / "raw"
            landing_dir = Path(directory) / "landing"
            counts = generate_olist_csvs(raw_dir, n_orders=200, seed=7, dirty_rate=0.02)
            self.assertEqual(len(counts), 7)
            raw = extract(raw_dir)
            self.assertIn("sellers", raw)
            q_path = Path(directory) / "q.parquet"
            clean, report = transform(raw, batch_date=BATCH_DATE, quarantine_path=q_path)
            self.assertTrue(validate(clean))
            self.assertGreater(report["orders"]["rejected"], 0)
            self.assertGreater(report["order_items"]["rejected"], 0)

            day_counts = slice_daily_landing(raw_dir, landing_dir, max_days=3)
            self.assertEqual(len(day_counts), 3)
            first_day = sorted(day_counts)[0]
            sliced_raw = extract(landing_dir / f"ds={first_day}")
            self.assertEqual(len(sliced_raw["orders"]), day_counts[first_day])

    def test_e2e_fixture_produces_exact_expected_quarantine_reasons(self):
        with tempfile.TemporaryDirectory() as directory:
            out_dir = Path(directory) / "fixture"
            manifest = generate_e2e_fixture(out_dir, orders_per_month=10)
            day1_raw = extract(out_dir / f"ds={manifest['day1_date']}")
            day1_clean, day1_report = transform(day1_raw, batch_date=manifest["day1_date"])
            self.assertTrue(validate(day1_clean))
            self.assertEqual(day1_report["orders"]["cleaned"], 60)
            self.assertEqual(sum(r["rejected"] for r in day1_report.values()), 0)

            existing = {
                "customers": set(day1_clean["customers"]["customer_id"]),
                "sellers": set(day1_clean["sellers"]["seller_id"]),
                "products": set(day1_clean["products"]["product_id"]),
                "orders": set(day1_clean["orders"]["order_id"]),
            }
            day2_raw = extract(out_dir / f"ds={manifest['day2_date']}")
            q_path = partition_quarantine_path(Path(directory) / "q", manifest["day2_date"])
            day2_clean, day2_report = transform(
                day2_raw,
                batch_date=manifest["day2_date"],
                existing_keys=existing,
                quarantine_path=q_path,
            )
            self.assertTrue(validate(day2_clean, existing_keys=existing))
            q_df = pd.read_parquet(q_path)
            self.assertEqual(len(q_df), manifest["expected_day2_quarantine_total"])
            reason_counts = q_df["rejection_reason"].value_counts().to_dict()
            self.assertEqual(reason_counts, manifest["expected_day2_quarantine_reasons"])
            self.assertEqual(sum(r["rejected"] for r in day2_report.values()), 9)


class PipelineTests(unittest.TestCase):
    def test_build_parser_parses_flags(self):
        parser = build_parser()
        args = parser.parse_args(
            [
                "--batch-date",
                "2024-06-01",
                "--load-method",
                "executemany",
                "--batch-id",
                "b1",
                "--payment-tolerance",
                "0.00",
                "--init-schema",
                "--skip-quality-log",
            ]
        )
        self.assertEqual(args.batch_date, "2024-06-01")
        self.assertEqual(args.load_method, "executemany")
        self.assertEqual(args.payment_tolerance, Decimal("0.00"))
        self.assertTrue(args.init_schema)
        self.assertTrue(args.skip_quality_log)

    @patch("ecommerce_pipeline.pipeline.persist_validation_report")
    @patch("ecommerce_pipeline.pipeline.load_partition")
    @patch("ecommerce_pipeline.pipeline.fetch_existing_raw_keys")
    @patch("ecommerce_pipeline.pipeline.init_warehouse")
    @patch("ecommerce_pipeline.pipeline.connect")
    def test_ingest_partition_end_to_end_mocked_db(
        self, mock_connect, mock_init, mock_fetch_keys, mock_load, mock_persist
    ):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn
        mock_fetch_keys.return_value = {
            "customers": set(),
            "sellers": set(),
            "products": set(),
            "orders": set(),
        }
        mock_load.return_value = {"raw.orders": 3}
        mock_persist.return_value = 29

        with tempfile.TemporaryDirectory() as directory:
            landing_dir = Path(directory) / "landing"
            ds_dir = landing_dir / f"ds={BATCH_DATE}"
            ds_dir.mkdir(parents=True)
            for name, frame in raw_tables().items():
                frame.to_csv(ds_dir / FILES[name], index=False)
            q_dir = Path(directory) / "quarantine"

            result = ingest_partition(
                BATCH_DATE,
                landing_dir=landing_dir,
                quarantine_dir=q_dir,
                batch_id="batch_unit",
                init_schema=True,
            )
            self.assertEqual(result["batch_date"], BATCH_DATE)
            self.assertEqual(result["audit_rows"], 29)
            self.assertTrue(Path(result["quarantine_path"]).is_file())
            mock_init.assert_called_once_with(mock_cursor)
            mock_load.assert_called_once()
            mock_persist.assert_called_once()

    @patch("ecommerce_pipeline.pipeline.ingest_partition")
    def test_cli_main_invokes_ingest_partition(self, mock_ingest):
        rc = main(["--batch-date", BATCH_DATE, "--skip-quality-log"])
        self.assertEqual(rc, 0)
        mock_ingest.assert_called_once()
