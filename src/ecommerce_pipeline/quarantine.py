"""Date-partitioned Parquet quarantine writer for rejected ingestion records."""

from __future__ import annotations

import json
import logging
import os
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ecommerce_pipeline.contracts import normalize_batch_date

QUARANTINE_COLUMNS = ["batch_date", "source_table", "rejection_reason", "record_payload"]

QUARANTINE_SCHEMA = pa.schema(
    [
        ("batch_date", pa.string()),
        ("source_table", pa.string()),
        ("rejection_reason", pa.string()),
        ("record_payload", pa.string()),
    ]
)


def partition_quarantine_path(quarantine_dir: Path, batch_date: date | str) -> Path:
    """Return canonical path: <quarantine_dir>/batch_date=YYYY-MM-DD/rejected_rows.parquet."""
    date_str = normalize_batch_date(batch_date).isoformat()
    return Path(quarantine_dir) / f"batch_date={date_str}" / "rejected_rows.parquet"


def capture_rejected(
    frame: pd.DataFrame,
    rejected_mask: pd.Series,
    source_table: str,
    reason: str,
    batch_date: date | str,
    bucket: list[pd.DataFrame],
) -> int:
    """Append rejected rows with reason metadata to bucket and return rejected count."""
    count = int(rejected_mask.sum())
    if count == 0:
        return 0
    date_str = normalize_batch_date(batch_date).isoformat()
    bad = frame.loc[rejected_mask]
    payloads = [
        json.dumps(rec, default=str, ensure_ascii=False) for rec in bad.to_dict(orient="records")
    ]
    bucket.append(
        pd.DataFrame(
            {
                "batch_date": [date_str] * count,
                "source_table": [source_table] * count,
                "rejection_reason": [reason] * count,
                "record_payload": payloads,
            }
        )
    )
    return count


def write_quarantine(
    rejected_chunks: list[pd.DataFrame],
    quarantine_path: Path,
    batch_date: date | str,
) -> int:
    """Atomically write rejected rows for a single batch_date partition to Parquet."""
    normalize_batch_date(batch_date)
    dest = Path(quarantine_path)
    dest.parent.mkdir(parents=True, exist_ok=True)

    if rejected_chunks:
        quarantine_df = pd.concat(rejected_chunks, ignore_index=True)[QUARANTINE_COLUMNS]
    else:
        quarantine_df = pd.DataFrame({col: pd.Series(dtype="object") for col in QUARANTINE_COLUMNS})

    table = pa.Table.from_pandas(quarantine_df, schema=QUARANTINE_SCHEMA, preserve_index=False)
    tmp_path: Path | None = None
    try:
        with NamedTemporaryFile(
            dir=dest.parent, prefix=".rejected_", suffix=".parquet.tmp", delete=False
        ) as tmp:
            tmp_path = Path(tmp.name)
        pq.write_table(table, tmp_path)
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    logging.info("Quarantine sink wrote %d rejected rows to %s", len(quarantine_df), dest)
    return len(quarantine_df)
