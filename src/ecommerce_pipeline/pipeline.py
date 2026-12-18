"""Main ETL CLI orchestrating Extract -> Transform (+Quarantine) -> Single-Pass Validate -> Load."""

from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv

from ecommerce_pipeline.extract import extract
from ecommerce_pipeline.load import connect, load
from ecommerce_pipeline.quality_monitor import persist_validation_report
from ecommerce_pipeline.transform import transform
from ecommerce_pipeline.validate import validate

PROJECT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_DIR / ".env", override=False)


def run_pipeline(
    raw_dir: Path | None = None,
    quarantine_path: Path | None = None,
    load_method: str = "copy",
    batch_id: str | None = None,
    log_quality_to_db: bool = True,
) -> dict[str, int]:
    """Execute the complete ETL pipeline and return inserted row counts per table."""
    resolved_raw_dir = Path(raw_dir) if raw_dir else PROJECT_DIR / "data/raw"
    resolved_quarantine = (
        Path(quarantine_path)
        if quarantine_path
        else PROJECT_DIR / "data/quarantine/rejected_rows.parquet"
    )
    resolved_batch_id = batch_id or f"batch_{uuid4().hex[:12]}"

    logging.info("Pipeline started (batch_id=%s, load_method=%s)", resolved_batch_id, load_method)
    t0 = time.perf_counter()

    raw = extract(resolved_raw_dir)
    clean, report = transform(raw, quarantine_path=resolved_quarantine)
    for name, counts in report.items():
        logging.info(
            "%s: input=%s duplicates=%s rejected=%s excluded=%s cleaned=%s",
            name,
            counts["input"],
            counts["duplicates"],
            counts["rejected"],
            counts["excluded"],
            counts["cleaned"],
        )

    logging.info("Single-pass validation started")
    validation_report = validate(clean, raise_on_failure=True)
    logging.info("Validation passed (%d checks)", len(validation_report.checks))

    t_load = time.perf_counter()
    inserted = load(clean, method=load_method, batch_id=resolved_batch_id)
    load_elapsed = time.perf_counter() - t_load
    total_target_rows = sum(
        len(clean[src]) for src in ("customers", "products", "dates", "items", "payments")
    )
    rows_per_sec = total_target_rows / max(load_elapsed, 1e-6)

    for table, count in inserted.items():
        source = {
            "dim_customers": "customers",
            "dim_products": "products",
            "dim_date": "dates",
            "fact_orders": "items",
            "fact_payments": "payments",
        }[table]
        logging.info(
            "%s: inserted=%s upserted_existing=%s",
            table,
            count,
            max(len(clean[source]) - count, 0),
        )
    logging.info(
        "Warehouse load completed via %s: %d rows in %.2fs (%.0f rows/s)",
        load_method,
        total_target_rows,
        load_elapsed,
        rows_per_sec,
    )

    if log_quality_to_db:
        try:
            with connect() as connection:
                persist_validation_report(
                    validation_report, connection, load_batch_id=resolved_batch_id
                )
                connection.commit()
        except Exception as exc:
            logging.warning("Could not persist quality checks to database: %s", exc)

    logging.info("Pipeline completed in %.2fs", time.perf_counter() - t0)
    return inserted


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the Olist E-Commerce ETL pipeline into PostgreSQL 16."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=PROJECT_DIR / "data/raw",
        help="Directory containing the 6 raw Olist CSV files.",
    )
    parser.add_argument(
        "--quarantine-path",
        type=Path,
        default=PROJECT_DIR / "data/quarantine/rejected_rows.parquet",
        help="Output Parquet path for rejected/dirty rows.",
    )
    parser.add_argument(
        "--load-method",
        choices=("copy", "executemany"),
        default="copy",
        help="PostgreSQL loading strategy (default: copy).",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Optional lineage batch identifier (auto-generated if omitted).",
    )
    parser.add_argument(
        "--skip-quality-log",
        action="store_true",
        help="Skip persisting single-pass validation checks to quality_checks.",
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
        run_pipeline(
            raw_dir=args.raw_dir,
            quarantine_path=args.quarantine_path,
            load_method=args.load_method,
            batch_id=args.batch_id,
            log_quality_to_db=not args.skip_quality_log,
        )
        return 0
    except Exception:
        logging.exception("Pipeline failed")
        raise


if __name__ == "__main__":
    raise SystemExit(main())
