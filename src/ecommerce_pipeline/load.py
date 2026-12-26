"""Partition-keyed PostgreSQL 16 loader for raw.* tables (COPY + TEMP staging and executemany)."""

from __future__ import annotations

import io
import os
from datetime import date
from pathlib import Path
from typing import Any
from uuid import uuid4

import pandas as pd
import psycopg
from psycopg import sql

from ecommerce_pipeline.contracts import RAW_TABLE_MAP, normalize_batch_date

PROJECT_DIR = Path(__file__).resolve().parents[2]
COPY_CHUNK_SIZE = 50_000

LOAD_ORDER: tuple[str, ...] = (
    "customers",
    "sellers",
    "categories",
    "products",
    "orders",
    "order_items",
    "order_payments",
)

TABLE_SPECS: dict[str, tuple[tuple[str, str], ...]] = {
    "customers": (
        ("customer_id", "TEXT"),
        ("customer_unique_id", "TEXT"),
        ("customer_zip_code_prefix", "TEXT"),
        ("customer_city", "TEXT"),
        ("customer_state", "CHAR(2)"),
    ),
    "sellers": (
        ("seller_id", "TEXT"),
        ("seller_zip_code_prefix", "TEXT"),
        ("seller_city", "TEXT"),
        ("seller_state", "CHAR(2)"),
    ),
    "categories": (
        ("product_category_name", "TEXT"),
        ("product_category_name_english", "TEXT"),
    ),
    "products": (
        ("product_id", "TEXT"),
        ("product_category_name", "TEXT"),
        ("product_name_length", "INTEGER"),
        ("product_description_length", "INTEGER"),
        ("product_photos_qty", "INTEGER"),
        ("product_weight_g", "INTEGER"),
        ("product_length_cm", "INTEGER"),
        ("product_height_cm", "INTEGER"),
        ("product_width_cm", "INTEGER"),
    ),
    "orders": (
        ("order_id", "TEXT"),
        ("customer_id", "TEXT"),
        ("order_status", "TEXT"),
        ("order_purchase_timestamp", "TIMESTAMP"),
        ("order_approved_at", "TIMESTAMP"),
        ("order_delivered_carrier_date", "TIMESTAMP"),
        ("order_delivered_customer_date", "TIMESTAMP"),
        ("order_estimated_delivery_date", "TIMESTAMP"),
    ),
    "order_items": (
        ("order_id", "TEXT"),
        ("order_item_id", "INTEGER"),
        ("product_id", "TEXT"),
        ("seller_id", "TEXT"),
        ("shipping_limit_date", "TIMESTAMP"),
        ("price", "NUMERIC(18, 2)"),
        ("freight_value", "NUMERIC(18, 2)"),
    ),
    "order_payments": (
        ("order_id", "TEXT"),
        ("payment_sequential", "INTEGER"),
        ("payment_type", "TEXT"),
        ("payment_installments", "INTEGER"),
        ("payment_value", "NUMERIC(18, 2)"),
    ),
}


def connect() -> psycopg.Connection[Any]:
    """Open a PostgreSQL connection from DATABASE_URL or DB_* environment variables."""
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg.connect(database_url, connect_timeout=10)

    options: dict[str, Any] = {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": os.getenv("DB_PORT", "5432"),
        "dbname": os.getenv("DB_NAME", "ecommerce_warehouse"),
        "user": os.getenv("DB_USER", os.getenv("USER", "postgres")),
        "connect_timeout": 10,
    }
    if os.getenv("DB_PASSWORD"):
        options["password"] = os.environ["DB_PASSWORD"]
    return psycopg.connect(**options)


def init_warehouse(cursor: Any, sql_path: Path | None = None) -> None:
    """Apply sql/init_warehouse.sql to initialize schemas, raw tables, and audit table."""
    target = Path(sql_path) if sql_path else PROJECT_DIR / "sql/init_warehouse.sql"
    cursor.execute(target.read_text(encoding="utf-8"))


def count_partition_rows(cursor: Any, schema: str, table: str, batch_date: date | str) -> int:
    """Count rows for a specific batch_date partition in schema.table."""
    resolved = normalize_batch_date(batch_date)
    cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {}.{} WHERE batch_date = %s").format(
            sql.Identifier(schema), sql.Identifier(table)
        ),
        (resolved,),
    )
    return int(cursor.fetchone()[0])


def fetch_existing_raw_keys(
    cursor: Any,
    *,
    exclude_batch_date: date | str | None = None,
) -> dict[str, set[str]]:
    """Fetch existing natural keys from raw.* tables for cross-batch FK validation."""
    resolved_exclude = (
        normalize_batch_date(exclude_batch_date) if exclude_batch_date is not None else None
    )
    queries = (
        ("customers", "customer_id", "customers"),
        ("sellers", "seller_id", "sellers"),
        ("products", "product_id", "products"),
        ("orders", "order_id", "orders"),
    )
    keys: dict[str, set[str]] = {}
    for logical_name, pk_col, table_name in queries:
        if resolved_exclude is not None:
            cursor.execute(
                sql.SQL("SELECT DISTINCT {} FROM raw.{} WHERE batch_date <> %s").format(
                    sql.Identifier(pk_col), sql.Identifier(table_name)
                ),
                (resolved_exclude,),
            )
        else:
            cursor.execute(
                sql.SQL("SELECT DISTINCT {} FROM raw.{}").format(
                    sql.Identifier(pk_col), sql.Identifier(table_name)
                )
            )
        keys[logical_name] = {row[0] for row in cursor.fetchall()}
    return keys


def _copy_dataframe(
    cursor: Any,
    temp_table_name: str,
    columns: list[str],
    frame: pd.DataFrame,
    chunk_size: int = COPY_CHUNK_SIZE,
) -> None:
    """Stream a DataFrame into a staging table using native COPY FROM STDIN."""
    if frame.empty:
        return

    col_sql = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, NULL '\\N')").format(
        sql.Identifier(temp_table_name), col_sql
    )
    with cursor.copy(copy_stmt) as copy:
        for start in range(0, len(frame), chunk_size):
            chunk = frame.iloc[start : start + chunk_size]
            buf = io.StringIO()
            chunk.to_csv(
                buf,
                columns=columns,
                index=False,
                header=False,
                na_rep="\\N",
                date_format="%Y-%m-%d %H:%M:%S",
            )
            copy.write(buf.getvalue())


def _to_python_scalar(val: Any) -> Any:
    """Convert pandas NA/NaT/numpy scalars to native Python values while keeping Decimal intact."""
    if pd.isna(val):
        return None
    if hasattr(val, "to_pydatetime"):
        return val.to_pydatetime()
    if hasattr(val, "item"):
        return val.item()
    return val


def _replace_table_via_copy(
    cursor: Any,
    logical_name: str,
    frame: pd.DataFrame,
    batch_date: date,
    batch_id: str,
) -> int:
    schema, table = RAW_TABLE_MAP[logical_name]
    spec = TABLE_SPECS[logical_name]
    columns = [col for col, _ in spec]
    temp_name = f"stg_raw_{table}"

    cursor.execute(
        sql.SQL("DELETE FROM {}.{} WHERE batch_date = %s").format(
            sql.Identifier(schema), sql.Identifier(table)
        ),
        (batch_date,),
    )
    if frame.empty:
        return 0

    col_defs = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(col), sql.SQL(col_type)) for col, col_type in spec
    )
    cursor.execute(
        sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
            sql.Identifier(temp_name), col_defs
        )
    )
    _copy_dataframe(cursor, temp_name, columns, frame)

    insert_cols = sql.SQL(", ").join(
        sql.Identifier(c) for c in [*columns, "batch_date", "load_batch_id"]
    )
    select_cols = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    cursor.execute(
        sql.SQL("INSERT INTO {}.{} ({}) SELECT {}, %s, %s FROM {}").format(
            sql.Identifier(schema),
            sql.Identifier(table),
            insert_cols,
            select_cols,
            sql.Identifier(temp_name),
        ),
        (batch_date, batch_id),
    )
    return len(frame)


def _replace_table_via_executemany(
    cursor: Any,
    logical_name: str,
    frame: pd.DataFrame,
    batch_date: date,
    batch_id: str,
) -> int:
    schema, table = RAW_TABLE_MAP[logical_name]
    columns = [col for col, _ in TABLE_SPECS[logical_name]]

    cursor.execute(
        sql.SQL("DELETE FROM {}.{} WHERE batch_date = %s").format(
            sql.Identifier(schema), sql.Identifier(table)
        ),
        (batch_date,),
    )
    if frame.empty:
        return 0

    insert_cols = sql.SQL(", ").join(
        sql.Identifier(c) for c in [*columns, "batch_date", "load_batch_id"]
    )
    placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in range(len(columns) + 2))
    stmt = sql.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
        sql.Identifier(schema), sql.Identifier(table), insert_cols, placeholders
    )
    rows = (
        tuple(_to_python_scalar(v) for v in row) + (batch_date, batch_id)
        for row in frame[columns].itertuples(index=False, name=None)
    )
    cursor.executemany(stmt, rows)
    return len(frame)


def load_partition(
    clean: dict[str, pd.DataFrame],
    batch_date: date | str,
    *,
    method: str = "copy",
    batch_id: str | None = None,
    connection: Any | None = None,
) -> dict[str, int]:
    """Atomically replace a single batch_date slice across all 7 raw.* tables.

    Args:
        clean: Cleaned DataFrames dict produced by transform().
        batch_date: Logical partition date (YYYY-MM-DD or datetime.date).
        method: 'copy' (COPY FROM STDIN + TEMP staging) or 'executemany' baseline.
        batch_id: Optional lineage identifier stamped on all loaded rows.
        connection: Optional existing psycopg connection (caller manages commit/rollback).
    """
    if method not in ("copy", "executemany"):
        raise ValueError(f"Unsupported load method: {method!r}. Expected 'copy' or 'executemany'.")

    resolved_date = normalize_batch_date(batch_date)
    resolved_batch_id = batch_id or f"batch_{resolved_date.isoformat()}_{uuid4().hex[:8]}"

    def _run(cur: Any) -> dict[str, int]:
        counts: dict[str, int] = {}
        loader = _replace_table_via_copy if method == "copy" else _replace_table_via_executemany
        for logical_name in LOAD_ORDER:
            schema, table = RAW_TABLE_MAP[logical_name]
            counts[f"{schema}.{table}"] = loader(
                cur, logical_name, clean[logical_name], resolved_date, resolved_batch_id
            )
        return counts

    if connection is not None:
        with connection.cursor() as cursor:
            return _run(cursor)

    with connect() as owned_conn:
        with owned_conn.cursor() as cursor:
            return _run(cursor)
