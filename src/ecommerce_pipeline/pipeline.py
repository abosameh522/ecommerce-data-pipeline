"""Date-partitioned ingestion runner and CLI (ecommerce-ingest)."""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

from dotenv import load_dotenv

from ecommerce_pipeline.contracts import DEFAULT_PAYMENT_TOLERANCE, normalize_batch_date
from ecommerce_pipeline.extract import extract
from ecommerce_pipeline.load import (
    connect,
    fetch_existing_raw_keys,
    init_warehouse,
    load_partition,
)
from ecommerce_pipeline.quality_monitor import persist_validation_report
from ecommerce_pipeline.quarantine import partition_quarantine_path
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate

PROJECT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_DIR / ".env", override=False)


def ingest_partition(
    batch_date: date | str,
    *,
    landing_dir: Path | None = None,
    raw_dir: Path | None = None,
    quarantine_dir: Path | None = None,
    load_method: str = "copy",
    batch_id: str | None = None,
    payment_tolerance: Decimal = DEFAULT_PAYMENT_TOLERANCE,
    init_schema: bool = False,
    log_quality_to_db: bool = True,
    connection: Any | None = None,
) -> dict[str, Any]:
    """Ingest one daily landing partition into raw.*, quarantine Parquet, and audit log.

    Executes Extract -> Transform (+quarantine) -> Single-Pass Validate -> atomic
    partition replacement in raw.* and idempotent upsert into audit.dq_audit_log.
    """
    resolved_date = normalize_batch_date(batch_date)
    date_str = resolved_date.isoformat()
    resolved_raw_dir = (
        Path(raw_dir)
        if raw_dir is not None
        else Path(landing_dir or PROJECT_DIR / "data/landing") / f"ds={date_str}"
    )
    resolved_quarantine_dir = (
        Path(quarantine_dir) if quarantine_dir is not None else PROJECT_DIR / "data/quarantine"
    )
    quarantine_path = partition_quarantine_path(resolved_quarantine_dir, resolved_date)
    resolved_batch_id = batch_id or f"batch_{date_str}_{uuid4().hex[:8]}"

    logging.info(
        "Partition ingest started (batch_date=%s, batch_id=%s, method=%s, source=%s)",
        date_str,
        resolved_batch_id,
        load_method,
        resolved_raw_dir,
    )
    t0 = time.perf_counter()

    def _execute(conn: Any) -> dict[str, Any]:
        with conn.cursor() as cursor:
            if init_schema:
                init_warehouse(cursor)
            existing_keys = fetch_existing_raw_keys(cursor, exclude_batch_date=resolved_date)

        raw = extract(resolved_raw_dir)
        clean, transform_report = transform(
            raw,
            batch_date=resolved_date,
            existing_keys=existing_keys,
            quarantine_path=quarantine_path,
            payment_tolerance=payment_tolerance,
        )
        for name, counts in transform_report.items():
            logging.info(
                "%s: input=%d duplicates=%d rejected=%d excluded=%d cleaned=%d",
                name,
                counts["input"],
                counts["duplicates"],
                counts["rejected"],
                counts["excluded"],
                counts["cleaned"],
            )

        validation_report = validate(
            clean,
            existing_keys=existing_keys,
            payment_tolerance=payment_tolerance,
            raise_on_failure=True,
        )
        logging.info("Validation passed (%d checks)", len(validation_report.checks))

        t_load = time.perf_counter()
        loaded_counts = load_partition(
            clean,
            resolved_date,
            method=load_method,
            batch_id=resolved_batch_id,
            connection=conn,
        )
        load_elapsed = time.perf_counter() - t_load
        total_rows = sum(loaded_counts.values())
        logging.info(
            "Loaded %d raw rows for batch_date=%s via %s in %.2fs (%.0f rows/s)",
            total_rows,
            date_str,
            load_method,
            load_elapsed,
            total_rows / max(load_elapsed, 1e-6),
        )

        audit_rows = 0
        if log_quality_to_db:
            audit_rows = persist_validation_report(
                validation_report,
                conn,
                batch_date=resolved_date,
                load_batch_id=resolved_batch_id,
                transform_report=transform_report,
            )

        quarantined_total = sum(counts["rejected"] for counts in transform_report.values())
        logging.info(
            "Partition ingest completed (batch_date=%s, quarantined=%d, audit_rows=%d, elapsed=%.2fs)",
            date_str,
            quarantined_total,
            audit_rows,
            time.perf_counter() - t0,
        )
        return {
            "batch_date": date_str,
            "batch_id": resolved_batch_id,
            "quarantine_path": str(quarantine_path),
            "quarantined_rows": quarantined_total,
            "audit_rows": audit_rows,
            "loaded_counts": loaded_counts,
            "transform_report": transform_report,
        }

    if connection is not None:
        return _execute(connection)

    with connect() as owned_conn:
        return _execute(owned_conn)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ingest a date-partitioned Olist landing slice into PostgreSQL raw.* tables."
    )
    parser.add_argument(
        "--batch-date",
        required=True,
        help="Logical partition date in YYYY-MM-DD format.",
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=PROJECT_DIR / "data/landing",
        help="Root directory containing ds=YYYY-MM-DD landing folders.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help="Explicit directory containing the 7 CSVs (overrides --landing-dir/ds=...).",
    )
    parser.add_argument(
        "--quarantine-dir",
        type=Path,
        default=PROJECT_DIR / "data/quarantine",
        help="Root directory for batch_date=YYYY-MM-DD/rejected_rows.parquet output.",
    )
    parser.add_argument(
        "--load-method",
        choices=("copy", "executemany"),
        default="copy",
        help="PostgreSQL loading method (default: copy).",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Optional lineage batch identifier (auto-generated if omitted).",
    )
    parser.add_argument(
        "--payment-tolerance",
        type=Decimal,
        default=DEFAULT_PAYMENT_TOLERANCE,
        help="Allowed ABS(SUM(payment_value) - SUM(price + freight_value)) tolerance in BRL.",
    )
    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Apply sql/init_warehouse.sql before ingesting the partition.",
    )
    parser.add_argument(
        "--skip-quality-log",
        action="store_true",
        help="Skip upserting validation and quarantine results into audit.dq_audit_log.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    (PROJECT_DIR / "logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(PROJECT_DIR / "logs/pipeline.log"),
            logging.StreamHandler(),
        ],
    )
    args = build_parser().parse_args(argv)
    try:
        ingest_partition(
            batch_date=args.batch_date,
            landing_dir=args.landing_dir,
            raw_dir=args.raw_dir,
            quarantine_dir=args.quarantine_dir,
            load_method=args.load_method,
            batch_id=args.batch_id,
            payment_tolerance=args.payment_tolerance,
            init_schema=args.init_schema,
            log_quality_to_db=not args.skip_quality_log,
        )
        return 0
    except Exception:
        logging.exception("Partition ingest failed")
        raise


if __name__ == "__main__":
    raise SystemExit(main())
