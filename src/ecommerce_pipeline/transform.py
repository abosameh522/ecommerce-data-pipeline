"""Transform raw 7-table Olist CSV drops with exact Decimal precision and quarantine."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd

from ecommerce_pipeline.contracts import (
    DEFAULT_PAYMENT_TOLERANCE,
    REASON_INVALID_CUSTOMER,
    REASON_INVALID_ITEM,
    REASON_INVALID_ORDER,
    REASON_INVALID_PAYMENT,
    REASON_INVALID_PRODUCT,
    REASON_INVALID_SELLER,
    REASON_INVERTED_TIMESTAMPS,
    REASON_MISSING_CATEGORY,
    REASON_ORPHAN_CUSTOMER,
    REASON_ORPHAN_ITEM_REF,
    REASON_ORPHAN_PAYMENT_ORDER,
    REASON_PAYMENT_MISMATCH,
    VALID_ORDER_STATUSES,
    has_inverted_lifecycle_timestamps,
    is_blank,
    normalize_batch_date,
    parse_decimal_money,
    parse_int_in_range,
    parse_optional_non_negative_int,
    valid_id_series,
    valid_state_series,
)
from ecommerce_pipeline.quarantine import capture_rejected, write_quarantine

PRODUCT_INT_COLUMNS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("product_name_length", ("product_name_length", "product_name_lenght")),
    ("product_description_length", ("product_description_length", "product_description_lenght")),
    ("product_photos_qty", ("product_photos_qty",)),
    ("product_weight_g", ("product_weight_g",)),
    ("product_length_cm", ("product_length_cm",)),
    ("product_height_cm", ("product_height_cm",)),
    ("product_width_cm", ("product_width_cm",)),
)

ORDER_OPTIONAL_TS_COLUMNS = (
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
)


def _clean_text(series: pd.Series) -> pd.Series:
    return series.fillna("").astype(str).str.strip()


def _clean_optional_text(series: pd.Series) -> pd.Series:
    stripped = series.map(lambda v: None if is_blank(v) else str(v).strip())
    return pd.Series(stripped, index=series.index, dtype="object")


def _parse_timestamp_column(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Parse timestamp strings; return (parsed_timestamps, is_invalid_non_blank_mask)."""
    if len(series) == 0:
        return (
            pd.Series([], index=series.index, dtype="datetime64[ns]"),
            pd.Series([], index=series.index, dtype="bool"),
        )
    blank_mask = series.map(is_blank).astype("bool")
    parsed = pd.to_datetime(series.where(~blank_mask, other=None), errors="coerce")
    parsed = pd.Series(parsed, index=series.index, dtype="datetime64[ns]")
    out_of_range = parsed.notna() & ~parsed.dt.year.between(1, 9999)
    parsed = parsed.where(~out_of_range, other=pd.NaT)
    invalid = (~blank_mask & parsed.isna()).astype("bool")
    return parsed, invalid


def _empty_decimal_series() -> pd.Series:
    return pd.Series(dtype="object")


def _decimal_column(values: list[Any], index: pd.Index) -> pd.Series:
    return pd.Series(values, index=index, dtype="object")


def transform(
    raw: dict[str, pd.DataFrame],
    *,
    batch_date: date | str,
    existing_keys: dict[str, set[str]] | None = None,
    quarantine_path: Path | None = None,
    payment_tolerance: Decimal = DEFAULT_PAYMENT_TOLERANCE,
) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, int]]]:
    """Clean, normalize, and quarantine invalid rows across all 7 Olist raw tables.

    Preserves all valid order statuses, uses exact Decimal(0.01) arithmetic for
    currency values, supports cross-batch FK lookups via ``existing_keys``, and
    atomically quarantines orders whose items and payments fail reconciliation.
    """
    resolved_date = normalize_batch_date(batch_date)
    prior = existing_keys or {}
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
    customers["customer_id"] = _clean_text(customers["customer_id"])
    customers["customer_unique_id"] = _clean_text(customers["customer_unique_id"])
    customers["customer_city"] = _clean_text(customers["customer_city"]).str.title()
    customers["customer_state"] = _clean_text(customers["customer_state"]).str.upper()
    if "customer_zip_code_prefix" in customers.columns:
        customers["customer_zip_code_prefix"] = _clean_optional_text(
            customers["customer_zip_code_prefix"]
        )
    else:
        customers["customer_zip_code_prefix"] = pd.Series(
            [None] * len(customers), index=customers.index, dtype="object"
        )

    good = (
        valid_id_series(customers["customer_id"])
        & valid_id_series(customers["customer_unique_id"])
        & valid_state_series(customers["customer_state"])
    )
    report["customers"]["rejected"] += capture_rejected(
        customers, ~good, "customers", REASON_INVALID_CUSTOMER, resolved_date, rejected_chunks
    )
    customers = customers.loc[
        good,
        [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
    ].copy()
    customers["customer_city"] = customers["customer_city"].replace("", "Unknown")

    # 2. Sellers
    sellers = tables["sellers"]
    sellers["seller_id"] = _clean_text(sellers["seller_id"])
    sellers["seller_city"] = _clean_text(sellers["seller_city"]).str.title()
    sellers["seller_state"] = _clean_text(sellers["seller_state"]).str.upper()
    if "seller_zip_code_prefix" in sellers.columns:
        sellers["seller_zip_code_prefix"] = _clean_optional_text(sellers["seller_zip_code_prefix"])
    else:
        sellers["seller_zip_code_prefix"] = pd.Series(
            [None] * len(sellers), index=sellers.index, dtype="object"
        )

    good = valid_id_series(sellers["seller_id"]) & valid_state_series(sellers["seller_state"])
    report["sellers"]["rejected"] += capture_rejected(
        sellers, ~good, "sellers", REASON_INVALID_SELLER, resolved_date, rejected_chunks
    )
    sellers = sellers.loc[
        good,
        ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    ].copy()
    sellers["seller_city"] = sellers["seller_city"].replace("", "Unknown")

    # 3. Category translations
    categories = tables["categories"]
    categories["product_category_name"] = _clean_text(categories["product_category_name"])
    categories["product_category_name_english"] = _clean_text(
        categories["product_category_name_english"]
    )
    good = categories["product_category_name"].ne("") & categories[
        "product_category_name_english"
    ].ne("")
    report["categories"]["rejected"] += capture_rejected(
        categories, ~good, "categories", REASON_MISSING_CATEGORY, resolved_date, rejected_chunks
    )
    categories = categories.loc[
        good, ["product_category_name", "product_category_name_english"]
    ].copy()

    # 4. Products
    products = tables["products"]
    products["product_id"] = _clean_text(products["product_id"])
    products["product_category_name"] = _clean_optional_text(products["product_category_name"])
    product_valid = valid_id_series(products["product_id"])

    parsed_product_cols: dict[str, pd.Series] = {}
    for target_col, source_candidates in PRODUCT_INT_COLUMNS:
        source_col = next((c for c in source_candidates if c in products.columns), None)
        if source_col is None:
            parsed_product_cols[target_col] = pd.Series(
                [pd.NA] * len(products), index=products.index, dtype="Int64"
            )
            continue
        col_ok: list[bool] = []
        col_vals: list[Any] = []
        for raw_val in products[source_col]:
            ok, parsed = parse_optional_non_negative_int(raw_val)
            col_ok.append(ok)
            col_vals.append(pd.NA if parsed is None else parsed)
        product_valid = product_valid & pd.Series(col_ok, index=products.index, dtype="bool")
        parsed_product_cols[target_col] = pd.Series(col_vals, index=products.index, dtype="Int64")

    report["products"]["rejected"] += capture_rejected(
        products, ~product_valid, "products", REASON_INVALID_PRODUCT, resolved_date, rejected_chunks
    )
    out_products = pd.DataFrame(
        {
            "product_id": products.loc[product_valid, "product_id"],
            "product_category_name": products.loc[product_valid, "product_category_name"],
        },
        index=products.index[product_valid],
    )
    for target_col, _ in PRODUCT_INT_COLUMNS:
        out_products[target_col] = parsed_product_cols[target_col].loc[product_valid]
    products = out_products

    # 5. Orders (retains all valid order statuses)
    orders = tables["orders"]
    orders["order_id"] = _clean_text(orders["order_id"])
    orders["customer_id"] = _clean_text(orders["customer_id"])
    orders["order_status"] = _clean_text(orders["order_status"]).str.lower()

    purchase_ts, purchase_invalid = _parse_timestamp_column(orders["order_purchase_timestamp"])
    purchase_ok = purchase_ts.notna() & ~purchase_invalid

    optional_ts: dict[str, pd.Series] = {}
    optional_ts_invalid = pd.Series(False, index=orders.index)
    for col in ORDER_OPTIONAL_TS_COLUMNS:
        if col in orders.columns:
            parsed_col, bad_col = _parse_timestamp_column(orders[col])
            optional_ts[col] = parsed_col
            optional_ts_invalid = optional_ts_invalid | bad_col
        else:
            optional_ts[col] = pd.Series(pd.NaT, index=orders.index, dtype="datetime64[ns]")

    order_fields_ok = (
        valid_id_series(orders["order_id"])
        & valid_id_series(orders["customer_id"])
        & orders["order_status"].isin(VALID_ORDER_STATUSES)
        & purchase_ok
        & ~optional_ts_invalid
    )
    report["orders"]["rejected"] += capture_rejected(
        orders, ~order_fields_ok, "orders", REASON_INVALID_ORDER, resolved_date, rejected_chunks
    )

    orders = orders.loc[order_fields_ok].copy()
    orders["order_purchase_timestamp"] = purchase_ts.loc[order_fields_ok]
    for col in ORDER_OPTIONAL_TS_COLUMNS:
        orders[col] = optional_ts[col].loc[order_fields_ok]

    inverted_mask = has_inverted_lifecycle_timestamps(
        orders["order_purchase_timestamp"],
        orders["order_approved_at"],
        orders["order_delivered_carrier_date"],
        orders["order_delivered_customer_date"],
    )
    report["orders"]["rejected"] += capture_rejected(
        orders,
        inverted_mask,
        "orders",
        REASON_INVERTED_TIMESTAMPS,
        resolved_date,
        rejected_chunks,
    )
    orders = orders.loc[~inverted_mask].copy()

    known_customers = set(customers["customer_id"]) | set(prior.get("customers", ()))
    good_cust_fk = orders["customer_id"].isin(known_customers)
    report["orders"]["rejected"] += capture_rejected(
        orders,
        ~good_cust_fk,
        "orders",
        REASON_ORPHAN_CUSTOMER,
        resolved_date,
        rejected_chunks,
    )
    orders = orders.loc[
        good_cust_fk,
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    ].copy()

    # 6. Order Items (exact Decimal money)
    items = tables["order_items"]
    items["order_id"] = _clean_text(items["order_id"])
    items["product_id"] = _clean_text(items["product_id"])
    items["seller_id"] = _clean_text(items["seller_id"])

    parsed_item_id = items["order_item_id"].map(lambda v: parse_int_in_range(v, minimum=1))
    parsed_price = items["price"].map(parse_decimal_money)
    parsed_freight = items["freight_value"].map(parse_decimal_money)
    if "shipping_limit_date" in items.columns:
        parsed_ship_limit, ship_limit_invalid = _parse_timestamp_column(
            items["shipping_limit_date"]
        )
    else:
        parsed_ship_limit = pd.Series(pd.NaT, index=items.index, dtype="datetime64[ns]")
        ship_limit_invalid = pd.Series(False, index=items.index)

    item_fields_ok = (
        valid_id_series(items["order_id"])
        & valid_id_series(items["product_id"])
        & valid_id_series(items["seller_id"])
        & parsed_item_id.notna()
        & parsed_price.notna()
        & parsed_freight.notna()
        & ~ship_limit_invalid
    )
    report["order_items"]["rejected"] += capture_rejected(
        items,
        ~item_fields_ok,
        "order_items",
        REASON_INVALID_ITEM,
        resolved_date,
        rejected_chunks,
    )

    valid_idx = items.index[item_fields_ok]
    if len(valid_idx) > 0:
        items_clean = pd.DataFrame(
            {
                "order_id": items.loc[valid_idx, "order_id"],
                "order_item_id": pd.Series(
                    [int(v) for v in parsed_item_id.loc[valid_idx]], index=valid_idx, dtype="int64"
                ),
                "product_id": items.loc[valid_idx, "product_id"],
                "seller_id": items.loc[valid_idx, "seller_id"],
                "shipping_limit_date": parsed_ship_limit.loc[valid_idx],
                "price": _decimal_column(list(parsed_price.loc[valid_idx]), valid_idx),
                "freight_value": _decimal_column(list(parsed_freight.loc[valid_idx]), valid_idx),
            },
            index=valid_idx,
        )
    else:
        items_clean = pd.DataFrame(
            {
                "order_id": pd.Series(dtype="object"),
                "order_item_id": pd.Series(dtype="int64"),
                "product_id": pd.Series(dtype="object"),
                "seller_id": pd.Series(dtype="object"),
                "shipping_limit_date": pd.Series(dtype="datetime64[ns]"),
                "price": _empty_decimal_series(),
                "freight_value": _empty_decimal_series(),
            }
        )

    known_orders = set(orders["order_id"]) | set(prior.get("orders", ()))
    known_products = set(products["product_id"]) | set(prior.get("products", ()))
    known_sellers = set(sellers["seller_id"]) | set(prior.get("sellers", ()))
    good_item_fk = (
        items_clean["order_id"].isin(known_orders)
        & items_clean["product_id"].isin(known_products)
        & items_clean["seller_id"].isin(known_sellers)
    )
    report["order_items"]["rejected"] += capture_rejected(
        items_clean,
        ~good_item_fk,
        "order_items",
        REASON_ORPHAN_ITEM_REF,
        resolved_date,
        rejected_chunks,
    )
    items_clean = items_clean.loc[good_item_fk].copy()

    # 7. Order Payments (exact Decimal money)
    payments = tables["order_payments"]
    payments["order_id"] = _clean_text(payments["order_id"])
    payments["payment_type"] = _clean_text(payments["payment_type"]).str.lower()

    parsed_seq = payments["payment_sequential"].map(lambda v: parse_int_in_range(v, minimum=1))
    parsed_installments = payments["payment_installments"].map(
        lambda v: parse_int_in_range(v, minimum=0)
    )
    parsed_payment_val = payments["payment_value"].map(parse_decimal_money)

    payment_fields_ok = (
        valid_id_series(payments["order_id"])
        & parsed_seq.notna()
        & parsed_installments.notna()
        & parsed_payment_val.notna()
        & payments["payment_type"].ne("")
    )
    report["order_payments"]["rejected"] += capture_rejected(
        payments,
        ~payment_fields_ok,
        "order_payments",
        REASON_INVALID_PAYMENT,
        resolved_date,
        rejected_chunks,
    )

    valid_pay_idx = payments.index[payment_fields_ok]
    if len(valid_pay_idx) > 0:
        payments_clean = pd.DataFrame(
            {
                "order_id": payments.loc[valid_pay_idx, "order_id"],
                "payment_sequential": pd.Series(
                    [int(v) for v in parsed_seq.loc[valid_pay_idx]],
                    index=valid_pay_idx,
                    dtype="int64",
                ),
                "payment_type": payments.loc[valid_pay_idx, "payment_type"],
                "payment_installments": pd.Series(
                    [int(v) for v in parsed_installments.loc[valid_pay_idx]],
                    index=valid_pay_idx,
                    dtype="int64",
                ),
                "payment_value": _decimal_column(
                    list(parsed_payment_val.loc[valid_pay_idx]), valid_pay_idx
                ),
            },
            index=valid_pay_idx,
        )
    else:
        payments_clean = pd.DataFrame(
            {
                "order_id": pd.Series(dtype="object"),
                "payment_sequential": pd.Series(dtype="int64"),
                "payment_type": pd.Series(dtype="object"),
                "payment_installments": pd.Series(dtype="int64"),
                "payment_value": _empty_decimal_series(),
            }
        )

    good_pay_fk = payments_clean["order_id"].isin(known_orders)
    report["order_payments"]["rejected"] += capture_rejected(
        payments_clean,
        ~good_pay_fk,
        "order_payments",
        REASON_ORPHAN_PAYMENT_ORDER,
        resolved_date,
        rejected_chunks,
    )
    payments_clean = payments_clean.loc[good_pay_fk].copy()

    # 8. Cross-table payment-to-order reconciliation for orders arriving with both items & payments
    # Skip orders with conflicting duplicate child PKs so validate() fails on the PK conflict
    # instead of double-counting rows and quarantining them as payment mismatches.
    dup_item_orders = set(
        items_clean.loc[
            items_clean.duplicated(subset=["order_id", "order_item_id"], keep=False), "order_id"
        ]
    )
    dup_pay_orders = set(
        payments_clean.loc[
            payments_clean.duplicated(subset=["order_id", "payment_sequential"], keep=False),
            "order_id",
        ]
    )
    common_orders = (
        (set(items_clean["order_id"]) & set(payments_clean["order_id"]))
        - dup_item_orders
        - dup_pay_orders
    )
    if common_orders:
        item_totals: dict[str, Decimal] = {}
        for oid, price, freight in zip(
            items_clean["order_id"], items_clean["price"], items_clean["freight_value"], strict=True
        ):
            if oid in common_orders:
                item_totals[oid] = item_totals.get(oid, Decimal("0.00")) + price + freight

        pay_totals: dict[str, Decimal] = {}
        for oid, val in zip(
            payments_clean["order_id"], payments_clean["payment_value"], strict=True
        ):
            if oid in common_orders:
                pay_totals[oid] = pay_totals.get(oid, Decimal("0.00")) + val

        mismatched = {
            oid
            for oid in common_orders
            if abs(pay_totals[oid] - item_totals[oid]) > payment_tolerance
        }
        if mismatched:
            bad_orders = orders["order_id"].isin(mismatched)
            bad_items = items_clean["order_id"].isin(mismatched)
            bad_payments = payments_clean["order_id"].isin(mismatched)
            report["orders"]["rejected"] += capture_rejected(
                orders,
                bad_orders,
                "orders",
                REASON_PAYMENT_MISMATCH,
                resolved_date,
                rejected_chunks,
            )
            report["order_items"]["rejected"] += capture_rejected(
                items_clean,
                bad_items,
                "order_items",
                REASON_PAYMENT_MISMATCH,
                resolved_date,
                rejected_chunks,
            )
            report["order_payments"]["rejected"] += capture_rejected(
                payments_clean,
                bad_payments,
                "order_payments",
                REASON_PAYMENT_MISMATCH,
                resolved_date,
                rejected_chunks,
            )
            orders = orders.loc[~bad_orders].copy()
            items_clean = items_clean.loc[~bad_items].copy()
            payments_clean = payments_clean.loc[~bad_payments].copy()

    clean: dict[str, pd.DataFrame] = {
        "customers": customers,
        "sellers": sellers,
        "categories": categories,
        "products": products,
        "orders": orders,
        "order_items": items_clean,
        "order_payments": payments_clean,
    }
    for name, counts in report.items():
        counts["cleaned"] = len(clean[name])

    if quarantine_path is not None:
        write_quarantine(rejected_chunks, quarantine_path, resolved_date)

    return clean, report
