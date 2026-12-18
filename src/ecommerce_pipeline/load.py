"""High-throughput PostgreSQL 16 star-schema loader (COPY + TEMP staging upsert & executemany)."""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import pandas as pd
import psycopg
from psycopg import sql

PROJECT_DIR = Path(__file__).resolve().parents[2]
COPY_CHUNK_SIZE = 50_000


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


def count_rows(cursor: Any, table: str) -> int:
    """Count rows in a table using a properly quoted SQL identifier."""
    cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(sql.Identifier(table)))
    return int(cursor.fetchone()[0])


def _copy_dataframe(
    cursor: Any,
    table_name: str,
    columns: list[str],
    frame: pd.DataFrame,
    chunk_size: int = COPY_CHUNK_SIZE,
) -> None:
    """Stream a DataFrame into a PostgreSQL table using native COPY FROM STDIN."""
    if frame.empty:
        return

    col_sql = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    copy_stmt = sql.SQL(
        "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, NULL '\\N')"
    ).format(sql.Identifier(table_name), col_sql)

    with cursor.copy(copy_stmt) as copy:
        for start in range(0, len(frame), chunk_size):
            chunk = frame.iloc[start : start + chunk_size]
            buf = io.StringIO()
            chunk.to_csv(buf, columns=columns, index=False, header=False, na_rep="\\N")
            copy.write(buf.getvalue())


def _prepare_fact_orders(
    clean: dict[str, pd.DataFrame],
    customer_keys: dict[str, int],
    product_keys: dict[str, int],
) -> pd.DataFrame:
    """Join order items with order-level SLA attributes and surrogate keys."""
    items = clean["items"]
    orders = clean["orders"]
    if items.empty:
        return pd.DataFrame(
            columns=[
                "order_id",
                "order_item_id",
                "customer_key",
                "product_key",
                "date_key",
                "seller_id",
                "quantity",
                "unit_price",
                "freight_value",
                "total_amount",
                "order_purchase_timestamp",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
                "delivery_days",
                "is_late_delivery",
            ]
        )

    order_cols = ["order_id", "customer_id", "date_key"]
    for optional in (
        "purchase_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "delivery_days",
        "is_late_delivery",
    ):
        if optional in orders.columns:
            order_cols.append(optional)

    merged = items.merge(orders[order_cols], on="order_id", how="inner")
    merged["customer_key"] = merged["customer_id"].map(customer_keys)
    merged["product_key"] = merged["product_id"].map(product_keys)
    merged["date_key"] = merged["date_key"].astype(int)
    merged["unit_price"] = merged["unit_price"].round(2)
    merged["freight_value"] = (
        merged["freight_value"].round(2) if "freight_value" in merged.columns else 0.0
    )
    merged["total_amount"] = merged["total_amount"].round(2)
    if "seller_id" not in merged.columns:
        merged["seller_id"] = None
    merged["order_purchase_timestamp"] = (
        merged["purchase_date"] if "purchase_date" in merged.columns else pd.NaT
    )
    for col in ("order_delivered_customer_date", "order_estimated_delivery_date"):
        if col not in merged.columns:
            merged[col] = pd.NaT
    if "delivery_days" not in merged.columns:
        merged["delivery_days"] = pd.NA
    if "is_late_delivery" not in merged.columns:
        merged["is_late_delivery"] = pd.NA

    return merged[
        [
            "order_id",
            "order_item_id",
            "customer_key",
            "product_key",
            "date_key",
            "seller_id",
            "quantity",
            "unit_price",
            "freight_value",
            "total_amount",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_days",
            "is_late_delivery",
        ]
    ]


def _prepare_fact_payments(
    clean: dict[str, pd.DataFrame],
    customer_keys: dict[str, int],
) -> pd.DataFrame:
    """Join payments with order customer/date surrogate keys."""
    payments = clean["payments"]
    orders = clean["orders"]
    if payments.empty:
        return pd.DataFrame(
            columns=[
                "order_id",
                "payment_sequential",
                "customer_key",
                "date_key",
                "payment_type",
                "payment_installments",
                "payment_amount",
            ]
        )

    merged = payments.merge(
        orders[["order_id", "customer_id", "date_key"]], on="order_id", how="inner"
    )
    merged["customer_key"] = merged["customer_id"].map(customer_keys)
    merged["date_key"] = merged["date_key"].astype(int)
    if "payment_installments" not in merged.columns:
        merged["payment_installments"] = 1
    merged["payment_amount"] = merged["payment_amount"].round(2)

    return merged[
        [
            "order_id",
            "payment_sequential",
            "customer_key",
            "date_key",
            "payment_type",
            "payment_installments",
            "payment_amount",
        ]
    ]


def _to_python_scalar(val: Any) -> Any:
    """Convert pandas NA/NaT/numpy scalars to native Python values for executemany."""
    if pd.isna(val):
        return None
    if hasattr(val, "item"):
        return val.item()
    return val


def _load_via_copy(
    cursor: Any,
    clean: dict[str, pd.DataFrame],
    batch_id: str,
) -> dict[str, int]:
    """High-throughput COPY into TEMP staging tables + set-based ON CONFLICT DO UPDATE."""
    inserted: dict[str, int] = {}

    # 1. dim_customers (SCD Type 1 upsert)
    before = count_rows(cursor, "dim_customers")
    if not clean["customers"].empty:
        cursor.execute(
            """
            CREATE TEMP TABLE stg_dim_customers (
                customer_id TEXT,
                customer_unique_id TEXT,
                city TEXT,
                state CHAR(2)
            ) ON COMMIT DROP
            """
        )
        _copy_dataframe(
            cursor,
            "stg_dim_customers",
            ["customer_id", "customer_unique_id", "city", "state"],
            clean["customers"],
        )
        cursor.execute(
            """
            INSERT INTO dim_customers (customer_id, customer_unique_id, city, state, load_batch_id)
            SELECT customer_id, customer_unique_id, city, state, %s
            FROM stg_dim_customers
            ON CONFLICT (customer_id) DO UPDATE SET
                customer_unique_id = EXCLUDED.customer_unique_id,
                city = EXCLUDED.city,
                state = EXCLUDED.state,
                load_batch_id = EXCLUDED.load_batch_id,
                loaded_at = CURRENT_TIMESTAMP
            """,
            (batch_id,),
        )
    inserted["dim_customers"] = count_rows(cursor, "dim_customers") - before

    # 2. dim_products (SCD Type 1 upsert)
    before = count_rows(cursor, "dim_products")
    if not clean["products"].empty:
        cursor.execute(
            """
            CREATE TEMP TABLE stg_dim_products (
                product_id TEXT,
                category TEXT
            ) ON COMMIT DROP
            """
        )
        _copy_dataframe(cursor, "stg_dim_products", ["product_id", "category"], clean["products"])
        cursor.execute(
            """
            INSERT INTO dim_products (product_id, category, load_batch_id)
            SELECT product_id, category, %s
            FROM stg_dim_products
            ON CONFLICT (product_id) DO UPDATE SET
                category = EXCLUDED.category,
                load_batch_id = EXCLUDED.load_batch_id,
                loaded_at = CURRENT_TIMESTAMP
            """,
            (batch_id,),
        )
    inserted["dim_products"] = count_rows(cursor, "dim_products") - before

    # 3. dim_date (idempotent upsert)
    before = count_rows(cursor, "dim_date")
    if not clean["dates"].empty:
        cursor.execute(
            """
            CREATE TEMP TABLE stg_dim_date (
                date_key INTEGER,
                full_date DATE,
                year INTEGER,
                month INTEGER,
                day INTEGER
            ) ON COMMIT DROP
            """
        )
        _copy_dataframe(
            cursor,
            "stg_dim_date",
            ["date_key", "full_date", "year", "month", "day"],
            clean["dates"],
        )
        cursor.execute(
            """
            INSERT INTO dim_date (date_key, full_date, year, month, day, load_batch_id)
            SELECT date_key, full_date, year, month, day, %s
            FROM stg_dim_date
            ON CONFLICT (date_key) DO UPDATE SET
                full_date = EXCLUDED.full_date,
                year = EXCLUDED.year,
                month = EXCLUDED.month,
                day = EXCLUDED.day,
                load_batch_id = EXCLUDED.load_batch_id,
                loaded_at = CURRENT_TIMESTAMP
            """,
            (batch_id,),
        )
    inserted["dim_date"] = count_rows(cursor, "dim_date") - before

    # Lookup surrogate keys
    cursor.execute("SELECT customer_id, customer_key FROM dim_customers")
    customer_keys = dict(cursor.fetchall())
    cursor.execute("SELECT product_id, product_key FROM dim_products")
    product_keys = dict(cursor.fetchall())

    # 4. fact_orders (idempotent upsert)
    fact_orders_df = _prepare_fact_orders(clean, customer_keys, product_keys)
    before = count_rows(cursor, "fact_orders")
    if not fact_orders_df.empty:
        cursor.execute(
            """
            CREATE TEMP TABLE stg_fact_orders (
                order_id TEXT,
                order_item_id INTEGER,
                customer_key BIGINT,
                product_key BIGINT,
                date_key INTEGER,
                seller_id TEXT,
                quantity INTEGER,
                unit_price NUMERIC(12, 2),
                freight_value NUMERIC(12, 2),
                total_amount NUMERIC(14, 2),
                order_purchase_timestamp TIMESTAMP,
                order_delivered_customer_date TIMESTAMP,
                order_estimated_delivery_date TIMESTAMP,
                delivery_days NUMERIC(8, 2),
                is_late_delivery BOOLEAN
            ) ON COMMIT DROP
            """
        )
        _copy_dataframe(
            cursor,
            "stg_fact_orders",
            list(fact_orders_df.columns),
            fact_orders_df,
        )
        cursor.execute(
            """
            INSERT INTO fact_orders (
                order_id, order_item_id, customer_key, product_key, date_key,
                seller_id, quantity, unit_price, freight_value, total_amount,
                order_purchase_timestamp, order_delivered_customer_date,
                order_estimated_delivery_date, delivery_days, is_late_delivery,
                load_batch_id
            )
            SELECT
                order_id, order_item_id, customer_key, product_key, date_key,
                seller_id, quantity, unit_price, freight_value, total_amount,
                order_purchase_timestamp, order_delivered_customer_date,
                order_estimated_delivery_date, delivery_days, is_late_delivery,
                %s
            FROM stg_fact_orders
            ON CONFLICT (order_id, order_item_id) DO UPDATE SET
                customer_key = EXCLUDED.customer_key,
                product_key = EXCLUDED.product_key,
                date_key = EXCLUDED.date_key,
                seller_id = EXCLUDED.seller_id,
                quantity = EXCLUDED.quantity,
                unit_price = EXCLUDED.unit_price,
                freight_value = EXCLUDED.freight_value,
                total_amount = EXCLUDED.total_amount,
                order_purchase_timestamp = EXCLUDED.order_purchase_timestamp,
                order_delivered_customer_date = EXCLUDED.order_delivered_customer_date,
                order_estimated_delivery_date = EXCLUDED.order_estimated_delivery_date,
                delivery_days = EXCLUDED.delivery_days,
                is_late_delivery = EXCLUDED.is_late_delivery,
                load_batch_id = EXCLUDED.load_batch_id,
                loaded_at = CURRENT_TIMESTAMP
            """,
            (batch_id,),
        )
    inserted["fact_orders"] = count_rows(cursor, "fact_orders") - before

    # 5. fact_payments (idempotent upsert)
    fact_payments_df = _prepare_fact_payments(clean, customer_keys)
    before = count_rows(cursor, "fact_payments")
    if not fact_payments_df.empty:
        cursor.execute(
            """
            CREATE TEMP TABLE stg_fact_payments (
                order_id TEXT,
                payment_sequential INTEGER,
                customer_key BIGINT,
                date_key INTEGER,
                payment_type TEXT,
                payment_installments INTEGER,
                payment_amount NUMERIC(14, 2)
            ) ON COMMIT DROP
            """
        )
        _copy_dataframe(
            cursor,
            "stg_fact_payments",
            list(fact_payments_df.columns),
            fact_payments_df,
        )
        cursor.execute(
            """
            INSERT INTO fact_payments (
                order_id, payment_sequential, customer_key, date_key,
                payment_type, payment_installments, payment_amount, load_batch_id
            )
            SELECT
                order_id, payment_sequential, customer_key, date_key,
                payment_type, payment_installments, payment_amount, %s
            FROM stg_fact_payments
            ON CONFLICT (order_id, payment_sequential) DO UPDATE SET
                customer_key = EXCLUDED.customer_key,
                date_key = EXCLUDED.date_key,
                payment_type = EXCLUDED.payment_type,
                payment_installments = EXCLUDED.payment_installments,
                payment_amount = EXCLUDED.payment_amount,
                load_batch_id = EXCLUDED.load_batch_id,
                loaded_at = CURRENT_TIMESTAMP
            """,
            (batch_id,),
        )
    inserted["fact_payments"] = count_rows(cursor, "fact_payments") - before

    return inserted


def _load_via_executemany(
    cursor: Any,
    clean: dict[str, pd.DataFrame],
    batch_id: str,
) -> dict[str, int]:
    """Row-by-row executemany baseline retained for PostgreSQL throughput benchmarking."""
    inserted: dict[str, int] = {}

    before = count_rows(cursor, "dim_customers")
    cursor.executemany(
        """INSERT INTO dim_customers (customer_id, customer_unique_id, city, state, load_batch_id)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (customer_id) DO UPDATE SET
               customer_unique_id = EXCLUDED.customer_unique_id,
               city = EXCLUDED.city,
               state = EXCLUDED.state,
               load_batch_id = EXCLUDED.load_batch_id,
               loaded_at = CURRENT_TIMESTAMP""",
        ((*row, batch_id) for row in clean["customers"].itertuples(index=False, name=None)),
    )
    inserted["dim_customers"] = count_rows(cursor, "dim_customers") - before

    before = count_rows(cursor, "dim_products")
    cursor.executemany(
        """INSERT INTO dim_products (product_id, category, load_batch_id)
           VALUES (%s, %s, %s)
           ON CONFLICT (product_id) DO UPDATE SET
               category = EXCLUDED.category,
               load_batch_id = EXCLUDED.load_batch_id,
               loaded_at = CURRENT_TIMESTAMP""",
        ((*row, batch_id) for row in clean["products"].itertuples(index=False, name=None)),
    )
    inserted["dim_products"] = count_rows(cursor, "dim_products") - before

    before = count_rows(cursor, "dim_date")
    cursor.executemany(
        """INSERT INTO dim_date (date_key, full_date, year, month, day, load_batch_id)
           VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT (date_key) DO UPDATE SET
               full_date = EXCLUDED.full_date,
               year = EXCLUDED.year,
               month = EXCLUDED.month,
               day = EXCLUDED.day,
               load_batch_id = EXCLUDED.load_batch_id,
               loaded_at = CURRENT_TIMESTAMP""",
        ((*row, batch_id) for row in clean["dates"].itertuples(index=False, name=None)),
    )
    inserted["dim_date"] = count_rows(cursor, "dim_date") - before

    cursor.execute("SELECT customer_id, customer_key FROM dim_customers")
    customer_keys = dict(cursor.fetchall())
    cursor.execute("SELECT product_id, product_key FROM dim_products")
    product_keys = dict(cursor.fetchall())

    fact_orders_df = _prepare_fact_orders(clean, customer_keys, product_keys)
    before = count_rows(cursor, "fact_orders")
    cursor.executemany(
        """INSERT INTO fact_orders (
               order_id, order_item_id, customer_key, product_key, date_key,
               seller_id, quantity, unit_price, freight_value, total_amount,
               order_purchase_timestamp, order_delivered_customer_date,
               order_estimated_delivery_date, delivery_days, is_late_delivery,
               load_batch_id
           )
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (order_id, order_item_id) DO UPDATE SET
               customer_key = EXCLUDED.customer_key,
               product_key = EXCLUDED.product_key,
               date_key = EXCLUDED.date_key,
               seller_id = EXCLUDED.seller_id,
               quantity = EXCLUDED.quantity,
               unit_price = EXCLUDED.unit_price,
               freight_value = EXCLUDED.freight_value,
               total_amount = EXCLUDED.total_amount,
               order_purchase_timestamp = EXCLUDED.order_purchase_timestamp,
               order_delivered_customer_date = EXCLUDED.order_delivered_customer_date,
               order_estimated_delivery_date = EXCLUDED.order_estimated_delivery_date,
               delivery_days = EXCLUDED.delivery_days,
               is_late_delivery = EXCLUDED.is_late_delivery,
               load_batch_id = EXCLUDED.load_batch_id,
               loaded_at = CURRENT_TIMESTAMP""",
        (
            tuple(_to_python_scalar(v) for v in row) + (batch_id,)
            for row in fact_orders_df.itertuples(index=False, name=None)
        ),
    )
    inserted["fact_orders"] = count_rows(cursor, "fact_orders") - before

    fact_payments_df = _prepare_fact_payments(clean, customer_keys)
    before = count_rows(cursor, "fact_payments")
    cursor.executemany(
        """INSERT INTO fact_payments (
               order_id, payment_sequential, customer_key, date_key,
               payment_type, payment_installments, payment_amount, load_batch_id
           )
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (order_id, payment_sequential) DO UPDATE SET
               customer_key = EXCLUDED.customer_key,
               date_key = EXCLUDED.date_key,
               payment_type = EXCLUDED.payment_type,
               payment_installments = EXCLUDED.payment_installments,
               payment_amount = EXCLUDED.payment_amount,
               load_batch_id = EXCLUDED.load_batch_id,
               loaded_at = CURRENT_TIMESTAMP""",
        (
            tuple(_to_python_scalar(v) for v in row) + (batch_id,)
            for row in fact_payments_df.itertuples(index=False, name=None)
        ),
    )
    inserted["fact_payments"] = count_rows(cursor, "fact_payments") - before

    return inserted


def load(
    clean: dict[str, pd.DataFrame],
    *,
    method: str = "copy",
    batch_id: str | None = None,
) -> dict[str, int]:
    """Atomically load dimensions, facts, and views into PostgreSQL.

    Args:
        clean: Cleaned DataFrames dict from transform().
        method: 'copy' (default high-throughput COPY + TEMP staging upsert)
            or 'executemany' (row-by-row baseline for benchmarking).
        batch_id: Optional lineage identifier stamped on all upserted rows.
    """
    if method not in ("copy", "executemany"):
        raise ValueError(f"Unsupported load method: {method!r}. Expected 'copy' or 'executemany'.")

    resolved_batch_id = batch_id or f"batch_{uuid4().hex[:12]}"

    with connect() as connection:
        with connection.cursor() as cursor:
            cursor.execute((PROJECT_DIR / "sql/create_tables.sql").read_text())
            if method == "copy":
                inserted = _load_via_copy(cursor, clean, resolved_batch_id)
            else:
                inserted = _load_via_executemany(cursor, clean, resolved_batch_id)
            cursor.execute((PROJECT_DIR / "sql/views.sql").read_text())
    return inserted
