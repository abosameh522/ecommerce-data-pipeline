"""Idempotent data quality audit logging into audit.dq_audit_log."""

from __future__ import annotations

import json
import logging
from datetime import date
from typing import Any

from ecommerce_pipeline.contracts import ValidationReport, normalize_batch_date

UPSERT_AUDIT_SQL = """
INSERT INTO audit.dq_audit_log (
    batch_date,
    load_batch_id,
    source_table,
    check_name,
    check_status,
    records_checked,
    records_failed,
    quarantined_rows,
    error_message,
    check_metadata,
    recorded_at
)
VALUES (
    %(batch_date)s,
    %(load_batch_id)s,
    %(source_table)s,
    %(check_name)s,
    %(check_status)s,
    %(records_checked)s,
    %(records_failed)s,
    %(quarantined_rows)s,
    %(error_message)s,
    %(check_metadata)s::jsonb,
    CURRENT_TIMESTAMP
)
ON CONFLICT (batch_date, check_name, source_table) DO UPDATE SET
    load_batch_id = EXCLUDED.load_batch_id,
    check_status = EXCLUDED.check_status,
    records_checked = EXCLUDED.records_checked,
    records_failed = EXCLUDED.records_failed,
    quarantined_rows = EXCLUDED.quarantined_rows,
    error_message = EXCLUDED.error_message,
    check_metadata = EXCLUDED.check_metadata,
    recorded_at = CURRENT_TIMESTAMP
"""


class QualityMonitor:
    """Buffers check and quarantine audit entries and upserts into audit.dq_audit_log."""

    def __init__(
        self,
        connection: Any,
        batch_date: date | str,
        load_batch_id: str,
    ):
        self.connection = connection
        self.batch_date = normalize_batch_date(batch_date)
        self.load_batch_id = load_batch_id
        self.checks: list[dict[str, Any]] = []

    def log_check(
        self,
        check_name: str,
        check_status: str,
        records_checked: int,
        records_failed: int = 0,
        *,
        source_table: str = "all",
        quarantined_rows: int = 0,
        error_message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Buffer a single audit entry for idempotent upsert."""
        self.checks.append(
            {
                "batch_date": self.batch_date,
                "load_batch_id": self.load_batch_id,
                "source_table": source_table,
                "check_name": check_name,
                "check_status": check_status,
                "records_checked": records_checked,
                "records_failed": records_failed,
                "quarantined_rows": quarantined_rows,
                "error_message": error_message,
                "check_metadata": json.dumps(metadata) if metadata else None,
            }
        )

    def add_report(self, report: ValidationReport) -> None:
        """Buffer all CheckResult entries from a ValidationReport."""
        for check in report.checks:
            self.log_check(
                check_name=check.check_name,
                check_status=check.check_status,
                records_checked=check.records_checked,
                records_failed=check.records_failed,
                source_table=check.source_table,
                quarantined_rows=check.quarantined_rows,
                error_message=check.error_message,
                metadata=check.metadata,
            )

    def add_transform_report(self, transform_report: dict[str, dict[str, int]]) -> None:
        """Buffer per-table quarantine summary rows from transform() accounting."""
        for source_table, counts in transform_report.items():
            rejected = counts.get("rejected", 0)
            status = "warn" if rejected > 0 else "pass"
            self.log_check(
                check_name="quarantine_row_count",
                check_status=status,
                records_checked=counts.get("input", 0),
                records_failed=rejected,
                source_table=source_table,
                quarantined_rows=rejected,
                metadata={
                    "duplicates": counts.get("duplicates", 0),
                    "excluded": counts.get("excluded", 0),
                    "cleaned": counts.get("cleaned", 0),
                },
            )

    def flush(self) -> int:
        """Upsert all buffered rows into audit.dq_audit_log and clear the buffer."""
        if not self.checks:
            return 0

        batch = list(self.checks)
        count = len(batch)
        with self.connection.cursor() as cursor:
            cursor.executemany(UPSERT_AUDIT_SQL, batch)
        logging.info(
            "Upserted %d audit checks for batch_date=%s into audit.dq_audit_log",
            count,
            self.batch_date.isoformat(),
        )
        self.checks.clear()
        return count


def persist_validation_report(
    report: ValidationReport,
    connection: Any,
    *,
    batch_date: date | str,
    load_batch_id: str,
    transform_report: dict[str, dict[str, int]] | None = None,
) -> int:
    """Idempotently persist validation checks and optional quarantine summaries."""
    monitor = QualityMonitor(connection, batch_date=batch_date, load_batch_id=load_batch_id)
    monitor.add_report(report)
    if transform_report is not None:
        monitor.add_transform_report(transform_report)
    return monitor.flush()
