"""Transform raw Olist tables into clean star-schema DataFrames with quarantine sink."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from ecommerce_pipeline.validate import require_unique

QUARANTINE_COLUMNS = ["source_table", "rejection_reason", "record_payload"]


def valid_number(series: pd.Series, upper_bound: float) -> pd.Series:
    """Exclusive bounds matching PostgreSQL INTEGER and NUMERIC column capacity."""
    return series.ge(0) & series.lt(upper_bound)


def valid_id(series: pd.Series) -> pd.Series:
    """Validate 32-character lowercase hexadecimal Olist identifiers."""
    return series.fillna("").str.fullmatch(r"[0-9a-f]{32}")


def _capture_rejected(
    frame: pd.DataFrame,
    rejected_mask: pd.Series,
    source_table: str,
    reason: str,
    bucket: list[pd.DataFrame],
) -> int:
    """Collect rejected rows with explicit rejection_reason for the quarantine sink."""
    count = int(rejected_mask.sum())
    if count == 0:
        return 0
    bad = frame.loc[rejected_mask]
    payloads = [
        json.dumps(rec, default=str, ensure_ascii=False)
        for rec in bad.to_dict(orient="records")
    ]
    bucket.append(
        pd.DataFrame(
            {
                "source_table": source_table,
                "rejection_reason": reason,
                "record_payload": payloads,
            }
        )
    )
    return count


def export_quarantine(rejected_chunks: list[pd.DataFrame], quarantine_path: Path) -> int:
    """Write quarantined dirty rows to a Parquet file and return total row count."""
    quarantine_path = Path(quarantine_path)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)
    if rejected_chunks:
        quarantine_df = pd.concat(rejected_chunks, ignore_index=True)
    else:
        quarantine_df = pd.DataFrame(columns=QUARANTINE_COLUMNS)
    quarantine_df.to_parquet(quarantine_path, index=False, engine="pyarrow")
    logging.info("Quarantine sink wrote %d rejected rows to %s", len(quarantine_df), quarantine_path)
    return len(quarantine_df)


def transform(
    raw: dict[str, pd.DataFrame],
    quarantine_path: Path | None = None,
) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, int]]]:
    """Clean, normalize, and enforce business rules on the 6 raw Olist tables.

    Preserves freight_value, seller_id, payment_installments, and delivery SLA
    timestamps. Rejected/dirty rows are collected with explicit rejection reasons
    and optionally written to `quarantine_path` as Parquet.
    """
    report: dict[str, dict[str, int]] = {}
    tables: dict[str, pd.DataFrame] = {}
    rejected_chunks: list[pd.DataFrame] = []

    for name, frame in raw.items():
        unique = frame.drop_duplicates().copy()
        report[name] = {
            "input": len(frame),
            "duplicates": len(frame) - len(unique),
            "rejected": 0,
            "excluded": 0,
        }
        tables[name] = unique

    # 1. Customers
    customers = tables["customers"]
    customers["customer_city"] = customers["customer_city"].str.strip().str.title()
    customers["customer_state"] = customers["customer_state"].str.strip().str.upper()
    good = (
        valid_id(customers["customer_id"])
        & valid_id(customers["customer_unique_id"])
        & customers["customer_state"].fillna("").str.fullmatch(r"[A-Z]{2}")
    )
    report["customers"]["rejected"] = _capture_rejected(
        customers, ~good, "customers", "invalid_customer_id_or_state", rejected_chunks
    )
    customers = customers.loc[
        good, ["customer_id", "customer_unique_id", "customer_city", "customer_state"]
    ].copy()
    customers["customer_city"] = customers["customer_city"].replace("", "Unknown").fillna("Unknown")
    customers = customers.rename(columns={"customer_city": "city", "customer_state": "state"})

    # 2. Categories & Products
    categories = tables["categories"].copy()
    for column in ["product_category_name", "product_category_name_english"]:
        categories[column] = categories[column].str.strip().replace("", pd.NA)
    good = categories[["product_category_name", "product_category_name_english"]].notna().all(axis=1)
    report["categories"]["rejected"] = _capture_rejected(
        categories, ~good, "categories", "missing_category_translation", rejected_chunks
    )
    categories = categories.loc[good].copy()
    require_unique(categories, ["product_category_name"], "categories")
    category_names = categories.set_index("product_category_name")["product_category_name_english"]

    products = tables["products"]
    good = valid_id(products["product_id"])
    report["products"]["rejected"] = _capture_rejected(
        products, ~good, "products", "invalid_product_id", rejected_chunks
    )
    products = products.loc[good, ["product_id", "product_category_name"]].copy()
    products["category"] = (
        products["product_category_name"].map(category_names).astype(object).fillna("Unknown")
    )
    products = products[["product_id", "category"]]

    # 3. Orders (with Delivery SLA timestamps)
    orders = tables["orders"]
    orders["order_status"] = orders["order_status"].str.strip().str.lower()
    delivered = orders["order_status"].eq("delivered")
    report["orders"]["excluded"] = int((~delivered).sum())

    order_cols = ["order_id", "customer_id", "order_purchase_timestamp"]
    has_delivered_ts = "order_delivered_customer_date" in orders.columns
    has_estimated_ts = "order_estimated_delivery_date" in orders.columns
    if has_delivered_ts:
        order_cols.append("order_delivered_customer_date")
    if has_estimated_ts:
        order_cols.append("order_estimated_delivery_date")

    orders = orders.loc[delivered, order_cols].copy()
    orders["purchase_date"] = pd.to_datetime(orders["order_purchase_timestamp"], errors="coerce")
    good = (
        valid_id(orders["order_id"])
        & valid_id(orders["customer_id"])
        & orders["purchase_date"].notna()
        & orders["purchase_date"].dt.year.between(1, 9999)
    )
    report["orders"]["rejected"] = _capture_rejected(
        orders, ~good, "orders", "invalid_order_id_or_timestamp", rejected_chunks
    )
    orders = orders.loc[good].copy()

    good_fk = orders["customer_id"].isin(customers["customer_id"])
    report["orders"]["rejected"] += _capture_rejected(
        orders, ~good_fk, "orders", "orphan_customer_id", rejected_chunks
    )
    orders = orders.loc[good_fk].copy()
    orders["date_key"] = orders["purchase_date"].dt.strftime("%Y%m%d").astype(int)

    if has_delivered_ts:
        orders["order_delivered_customer_date"] = pd.to_datetime(
            orders["order_delivered_customer_date"], errors="coerce"
        )
    else:
        orders["order_delivered_customer_date"] = pd.NaT

    if has_estimated_ts:
        orders["order_estimated_delivery_date"] = pd.to_datetime(
            orders["order_estimated_delivery_date"], errors="coerce"
        )
    else:
        orders["order_estimated_delivery_date"] = pd.NaT

    delta_days = (
        orders["order_delivered_customer_date"] - orders["purchase_date"]
    ).dt.total_seconds() / 86400.0
    orders["delivery_days"] = np.where(
        delta_days.notna() & delta_days.ge(0), delta_days.round(2), np.nan
    )
    both_sla = (
        orders["order_delivered_customer_date"].notna()
        & orders["order_estimated_delivery_date"].notna()
    )
    orders["is_late_delivery"] = pd.Series(pd.NA, index=orders.index, dtype="boolean")
    orders.loc[both_sla, "is_late_delivery"] = (
        orders.loc[both_sla, "order_delivered_customer_date"]
        > orders.loc[both_sla, "order_estimated_delivery_date"]
    )
    orders = orders[
        [
            "order_id",
            "customer_id",
            "purchase_date",
            "date_key",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_days",
            "is_late_delivery",
        ]
    ]

    # 4. Order Items (preserving freight_value & seller_id)
    items = tables["items"]
    items["order_item_id"] = pd.to_numeric(items["order_item_id"], errors="coerce")
    items["price"] = pd.to_numeric(items["price"], errors="coerce")
    has_freight = "freight_value" in items.columns
    if has_freight:
        items["freight_value"] = pd.to_numeric(items["freight_value"], errors="coerce")
        freight_ok = items["freight_value"].ge(0) & valid_number(
            items["freight_value"].round(2), 10**10
        )
    else:
        items["freight_value"] = 0.0
        freight_ok = pd.Series(True, index=items.index)

    if "seller_id" in items.columns:
        items["seller_id"] = items["seller_id"].astype(object).str.strip().replace("", None)
    else:
        items["seller_id"] = None

    good = (
        valid_id(items["order_id"])
        & valid_id(items["product_id"])
        & valid_number(items["order_item_id"], 2**31)
        & items["order_item_id"].gt(0)
        & items["order_item_id"].mod(1).eq(0)
        & items["price"].ge(0)
        & valid_number(items["price"].round(2), 10**10)
        & freight_ok
    )
    report["items"]["rejected"] = _capture_rejected(
        items, ~good, "items", "invalid_item_fields_or_price", rejected_chunks
    )
    items = items.loc[
        good, ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]
    ].copy()

    # Only non-delivered source orders are business-rule exclusions.
    # Children of invalid delivered orders are rejected, like other broken references.
    excluded_orders = tables["orders"].loc[~delivered, "order_id"]
    known_orders = pd.concat([orders["order_id"], excluded_orders])
    good_ref = items["product_id"].isin(products["product_id"]) & items["order_id"].isin(known_orders)
    report["items"]["rejected"] += _capture_rejected(
        items, ~good_ref, "items", "orphan_product_or_order_id", rejected_chunks
    )
    items = items.loc[good_ref].copy()

    good_delivered = items["order_id"].isin(orders["order_id"])
    report["items"]["excluded"] = int((~good_delivered).sum())
    items = items.loc[good_delivered].copy()
    items["order_item_id"] = items["order_item_id"].astype(int)
    items["quantity"] = 1
    items = items.rename(columns={"price": "unit_price"})
    items["total_amount"] = items["unit_price"]

    # 5. Payments (preserving payment_installments)
    payments = tables["payments"]
    payments["payment_sequential"] = pd.to_numeric(payments["payment_sequential"], errors="coerce")
    payments["payment_value"] = pd.to_numeric(payments["payment_value"], errors="coerce")
    payments["payment_type"] = payments["payment_type"].str.strip().str.lower()
    if "payment_installments" in payments.columns:
        payments["payment_installments"] = pd.to_numeric(
            payments["payment_installments"], errors="coerce"
        )
        installments_ok = (
            valid_number(payments["payment_installments"], 2**31)
            & payments["payment_installments"].mod(1).eq(0)
        )
    else:
        payments["payment_installments"] = 1
        installments_ok = pd.Series(True, index=payments.index)

    good = (
        valid_id(payments["order_id"])
        & valid_number(payments["payment_sequential"], 2**31)
        & payments["payment_sequential"].gt(0)
        & payments["payment_sequential"].mod(1).eq(0)
        & payments["payment_value"].ge(0)
        & valid_number(payments["payment_value"].round(2), 10**12)
        & payments["payment_type"].fillna("").ne("")
        & installments_ok
    )
    report["payments"]["rejected"] = _capture_rejected(
        payments, ~good, "payments", "invalid_payment_fields_or_amount", rejected_chunks
    )
    payments = payments.loc[
        good,
        [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
    ].copy()

    good_ref = payments["order_id"].isin(known_orders)
    report["payments"]["rejected"] += _capture_rejected(
        payments, ~good_ref, "payments", "orphan_payment_order_id", rejected_chunks
    )
    payments = payments.loc[good_ref].copy()

    good_delivered = payments["order_id"].isin(orders["order_id"])
    report["payments"]["excluded"] = int((~good_delivered).sum())
    payments = payments.loc[good_delivered].copy()
    payments["payment_sequential"] = payments["payment_sequential"].astype(int)
    payments["payment_installments"] = payments["payment_installments"].astype(int)
    payments = payments.rename(columns={"payment_value": "payment_amount"})

    # 6. Dates dimension
    dates = orders[["date_key", "purchase_date"]].drop_duplicates(subset=["date_key"]).copy()
    dates["full_date"] = dates["purchase_date"].dt.date
    dates["year"] = dates["purchase_date"].dt.year
    dates["month"] = dates["purchase_date"].dt.month
    dates["day"] = dates["purchase_date"].dt.day
    dates = dates[["date_key", "full_date", "year", "month", "day"]]

    clean = {
        "customers": customers,
        "products": products,
        "orders": orders,
        "items": items,
        "payments": payments,
        "dates": dates,
    }
    for name, counts in report.items():
        counts["cleaned"] = len(categories) if name == "categories" else len(clean[name])

    if quarantine_path is not None:
        export_quarantine(rejected_chunks, quarantine_path)

    return clean, report
