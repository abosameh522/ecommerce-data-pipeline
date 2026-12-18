"""Data quality monitoring that persists single-pass ValidationReport results to PostgreSQL."""

from __future__ import annotations

import json
import logging
from typing import Any

from ecommerce_pipeline.validate import ValidationReport


class QualityMonitor:
    """Persists pre-computed validation check results to quality_checks for trend analysis."""

    def __init__(self, connection: Any, load_batch_id: str | None = None):
        self.connection = connection
        self.load_batch_id = load_batch_id
        self.checks: list[dict[str, Any]] = []

    def log_check(
        self,
        check_name: str,
        check_status: str,
        records_checked: int,
        records_failed: int = 0,
        error_message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Buffer a single quality check result for batch persistence."""
        self.checks.append(
            {
                "load_batch_id": self.load_batch_id,
                "check_name": check_name,
                "check_status": check_status,
                "records_checked": records_checked,
                "records_failed": records_failed,
                "error_message": error_message,
                "check_metadata": json.dumps(metadata) if metadata else None,
            }
        )

    def add_report(self, report: ValidationReport) -> None:
        """Ingest all CheckResult entries from a single-pass ValidationReport."""
        for check in report.checks:
            self.log_check(
                check_name=check.check_name,
                check_status=check.check_status,
                records_checked=check.records_checked,
                records_failed=check.records_failed,
                error_message=check.error_message,
                metadata=check.metadata,
            )

    def flush(self) -> int:
        """Write all buffered check results to quality_checks and clear the buffer."""
        if not self.checks:
            return 0

        batch = list(self.checks)
        count = len(batch)
        with self.connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO quality_checks
                (load_batch_id, check_name, check_status, records_checked,
                 records_failed, error_message, check_metadata)
                VALUES (%(load_batch_id)s, %(check_name)s, %(check_status)s,
                        %(records_checked)s, %(records_failed)s,
                        %(error_message)s, %(check_metadata)s::jsonb)
                """,
                batch,
            )
        logging.info("Logged %d quality checks to database", count)
        self.checks.clear()
        return count


def persist_validation_report(
    report: ValidationReport,
    connection: Any,
    load_batch_id: str | None = None,
) -> int:
    """Persist a single-pass ValidationReport directly to PostgreSQL without re-validating."""
    monitor = QualityMonitor(connection, load_batch_id=load_batch_id)
    monitor.add_report(report)
    return monitor.flush()
