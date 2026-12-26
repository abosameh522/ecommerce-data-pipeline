"""Unit tests for pure helper functions in scripts/verify_e2e_backfill.py."""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import verify_e2e_backfill as verifier  # noqa: E402


class TestMemoryParsing:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("512KiB", 0.5),
            ("256.5MiB", 256.5),
            ("1.5GiB", 1536.0),
            ("100MB", pytest.approx(95.3674, rel=1e-3)),
            ("1GB", pytest.approx(953.6743, rel=1e-3)),
        ],
    )
    def test_parse_memory_to_mib(self, raw: str, expected: float) -> None:
        assert verifier.parse_memory_to_mib(raw) == expected

    def test_parse_memory_rejects_invalid_value(self) -> None:
        with pytest.raises(ValueError, match="Unrecognized"):
            verifier.parse_memory_to_mib("lots-of-ram")

    def test_parse_docker_stats_output_filters_and_sums(self) -> None:
        stdout = "\n".join(
            [
                '{"Name":"ecommerce_postgres_warehouse","MemUsage":"280MiB / 1.5GiB","MemPerc":"18.23%"}',
                '{"Name":"ecommerce_postgres_airflow","MemUsage":"72.5MiB / 512MiB","MemPerc":"14.16%"}',
                '{"Name":"ecommerce_airflow_scheduler","MemUsage":"0.5GiB / 1.5GiB","MemPerc":"33.33%"}',
                '{"Name":"unrelated_container","MemUsage":"999MiB / 2GiB","MemPerc":"49.95%"}',
            ]
        )
        stats = verifier.parse_docker_stats_output(
            stdout,
            container_filter=set(verifier.HEADLESS_CONTAINER_NAMES),
        )
        assert stats["total_used_mib"] == 864.5
        assert set(stats["containers"]) == set(verifier.HEADLESS_CONTAINER_NAMES)
        assert stats["containers"]["ecommerce_airflow_scheduler"]["used_mib"] == 512.0


class TestSnapshotHashingAndDiff:
    def test_hash_table_rows_is_order_independent_and_normalizes_types(self) -> None:
        rows_a = [
            ("o1", Decimal("10.50"), date(2024, 6, 1), datetime(2024, 6, 1, 0, 0, tzinfo=UTC)),
            ("o2", Decimal("20.00"), date(2024, 6, 2), None),
        ]
        rows_b = list(reversed(rows_a))
        hash_a = verifier.hash_table_rows(rows_a)
        hash_b = verifier.hash_table_rows(rows_b)
        assert hash_a == hash_b
        assert hash_a["row_count"] == 2

    def test_diff_warehouse_snapshots_reports_drift_and_missing_tables(self) -> None:
        base = {
            "marts.fct_orders": {"row_count": 10, "sha256": "aaa111222333"},
            "marts.dim_sellers": {"row_count": 4, "sha256": "bbb111222333"},
        }
        same = dict(base)
        assert verifier.diff_warehouse_snapshots(base, same, label="replay1") == []

        drifted = {
            "marts.fct_orders": {"row_count": 10, "sha256": "ccc999888777"},
        }
        failures = verifier.diff_warehouse_snapshots(base, drifted, label="replay2")
        assert len(failures) == 2
        assert any("marts.fct_orders drifted" in f for f in failures)
        assert any("missing table marts.dim_sellers" in f for f in failures)


class TestQuarantineAndScd2Validators:
    def test_validate_quarantine_histogram(self) -> None:
        expected = {"orphan_customer_id": 1, "payment_order_amount_mismatch": 3}
        assert (
            verifier.validate_quarantine_histogram(
                expected,
                4,
                expected_reasons=expected,
                expected_total=4,
                batch_date="2024-06-02",
            )
            == []
        )
        errs = verifier.validate_quarantine_histogram(
            {"orphan_customer_id": 1},
            1,
            expected_reasons=expected,
            expected_total=4,
            batch_date="2024-06-02",
        )
        assert len(errs) == 2

    def test_validate_scd2_rows_unchanged_and_relocated(self) -> None:
        d1 = datetime(2024, 6, 1, 0, 0, tzinfo=UTC)
        d2 = datetime(2024, 6, 2, 0, 0, tzinfo=UTC)

        unchanged = [(d1, None, True, "sao paulo", "SP", "01310")]
        assert (
            verifier.validate_scd2_rows(
                unchanged,
                entity_label="seller",
                entity_id="e1",
                expected_count=1,
                day1_date="2024-06-01",
                day2_date="2024-06-02",
            )
            == []
        )

        relocated = [
            (d1, d2, False, "sao paulo", "SP", "01310"),
            (d2, None, True, "rio de janeiro", "RJ", "20050"),
        ]
        assert (
            verifier.validate_scd2_rows(
                relocated,
                entity_label="seller",
                entity_id="e2",
                expected_count=2,
                day1_date="2024-06-01",
                day2_date="2024-06-02",
            )
            == []
        )

        overlapping = [
            (d1, datetime(2024, 6, 3, 0, 0, tzinfo=UTC), False, "sao paulo", "SP", "01310"),
            (d2, None, True, "rio de janeiro", "RJ", "20050"),
        ]
        errs = verifier.validate_scd2_rows(
            overlapping,
            entity_label="seller",
            entity_id="e2",
            expected_count=2,
            day1_date="2024-06-01",
            day2_date="2024-06-02",
        )
        assert any("overlapping" in e for e in errs)
