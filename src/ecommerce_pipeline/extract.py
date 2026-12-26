"""Extract raw Olist CSV tables with schema contract checks."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

FILES: dict[str, str] = {
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "categories": "product_category_name_translation.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
}

REQUIRED_COLUMNS: dict[str, set[str]] = {
    "customers": {"customer_id", "customer_unique_id", "customer_city", "customer_state"},
    "sellers": {"seller_id", "seller_city", "seller_state"},
    "products": {"product_id", "product_category_name"},
    "categories": {"product_category_name", "product_category_name_english"},
    "orders": {
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    },
    "order_items": {
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    },
    "order_payments": {
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    },
}


def extract(raw_dir: Path) -> dict[str, pd.DataFrame]:
    """Load all 7 Olist CSV files as raw strings and enforce required column contracts."""
    raw_dir = Path(raw_dir)
    missing = [name for name in FILES.values() if not (raw_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing raw files in {raw_dir}: {', '.join(missing)}")

    tables: dict[str, pd.DataFrame] = {}
    for name, filename in FILES.items():
        frame = pd.read_csv(
            raw_dir / filename,
            dtype=str,
            encoding="utf-8-sig",
            keep_default_na=False,
        )
        missing_columns = REQUIRED_COLUMNS[name] - set(frame.columns)
        if missing_columns:
            raise ValueError(f"{filename}: missing columns: {', '.join(sorted(missing_columns))}")
        tables[name] = frame
        logging.info("Loaded %s: %d rows", filename, len(frame))
    return tables
