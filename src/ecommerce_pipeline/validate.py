"""Single-pass validation for cleaned 7-table raw partitions."""

from __future__ import annotations

from decimal import Decimal

import pandas as pd

from ecommerce_pipeline.contracts import (
    DEFAULT_PAYMENT_TOLERANCE,
    MONEY_UPPER_BOUND,
    PG_INT_MAX,
    VALID_ORDER_STATUSES,
    CheckResult,
    ValidationReport,
    has_inverted_lifecycle_timestamps,
    is_valid_decimal_money,
)


def require_unique(frame: pd.DataFrame, columns: list[str], name: str) -> None:
    if frame[columns].isna().any().any():
        raise ValueError(f"{name}: null primary key in {columns}")
    if frame.duplicated(subset=columns).any():
        raise ValueError(f"{name}: duplicate primary key in {columns}")


def require_references(
    frame: pd.DataFrame,
    column: str,
    known_values: set[str],
    parent_name: str,
    name: str,
) -> None:
    missing = ~frame[column].isin(known_values)
    if missing.any():
        raise ValueError(f"{name}: {int(missing.sum())} missing {parent_name} references")


def require_decimal_amount(
    series: pd.Series,
    name: str,
    *,
    upper_bound: Decimal = MONEY_UPPER_BOUND,
) -> None:
    if not all(is_valid_decimal_money(v, upper_bound=upper_bound) for v in series):
        raise ValueError(f"{name}: must be exact non-negative Decimal(0.01) below {upper_bound}")


def require_integer_range(series: pd.Series, name: str, *, minimum: int) -> None:
    for val in series:
        if (
            isinstance(val, bool)
            or pd.isna(val)
            or not isinstance(val, int)
            and not (hasattr(val, "item") and isinstance(val.item(), int))
        ):
            raise ValueError(f"{name}: must be PostgreSQL INTEGER >= {minimum}")
        num = val.item() if hasattr(val, "item") else val
        if num < minimum or num >= PG_INT_MAX:
            raise ValueError(f"{name}: must be PostgreSQL INTEGER >= {minimum}")


def validate(
    clean: dict[str, pd.DataFrame],
    *,
    existing_keys: dict[str, set[str]] | None = None,
    payment_tolerance: Decimal = DEFAULT_PAYMENT_TOLERANCE,
    raise_on_failure: bool = True,
) -> ValidationReport:
    """Run PK, FK, Decimal precision, lifecycle, and reconciliation checks in one pass."""
    report = ValidationReport()
    prior = existing_keys or {}

    customers = clean["customers"]
    sellers = clean["sellers"]
    categories = clean["categories"]
    products = clean["products"]
    orders = clean["orders"]
    items = clean["order_items"]
    payments = clean["order_payments"]

    # 1. Primary key uniqueness checks (within batch_date partition)
    for frame, columns, name, check_name in [
        (customers, ["customer_id"], "customers", "customers_unique_id"),
        (sellers, ["seller_id"], "sellers", "sellers_unique_id"),
        (categories, ["product_category_name"], "categories", "categories_unique_name"),
        (products, ["product_id"], "products", "products_unique_id"),
        (orders, ["order_id"], "orders", "orders_unique_id"),
        (items, ["order_id", "order_item_id"], "order_items", "order_items_unique_composite"),
        (
            payments,
            ["order_id", "payment_sequential"],
            "order_payments",
            "order_payments_unique_composite",
        ),
    ]:
        total = len(frame)
        try:
            require_unique(frame, columns, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0, source_table=name))
        except ValueError as exc:
            null_cnt = int(frame[columns].isna().any(axis=1).sum())
            dup_cnt = int(frame.duplicated(subset=columns).sum())
            report.checks.append(
                CheckResult(
                    check_name,
                    "fail",
                    total,
                    max(null_cnt + dup_cnt, 1),
                    source_table=name,
                    error_message=str(exc),
                )
            )

    # 2. Cross-batch referential integrity checks
    known_customers = set(customers["customer_id"]) | set(prior.get("customers", ()))
    known_sellers = set(sellers["seller_id"]) | set(prior.get("sellers", ()))
    known_products = set(products["product_id"]) | set(prior.get("products", ()))
    known_orders = set(orders["order_id"]) | set(prior.get("orders", ()))

    for frame, column, known, parent_name, name, check_name in [
        (orders, "customer_id", known_customers, "customer_id", "orders", "orders_customer_fk"),
        (items, "order_id", known_orders, "order_id", "order_items", "order_items_order_fk"),
        (
            items,
            "product_id",
            known_products,
            "product_id",
            "order_items",
            "order_items_product_fk",
        ),
        (items, "seller_id", known_sellers, "seller_id", "order_items", "order_items_seller_fk"),
        (
            payments,
            "order_id",
            known_orders,
            "order_id",
            "order_payments",
            "order_payments_order_fk",
        ),
    ]:
        total = len(frame)
        try:
            require_references(frame, column, known, parent_name, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0, source_table=name))
        except ValueError as exc:
            missing = int((~frame[column].isin(known)).sum())
            report.checks.append(
                CheckResult(
                    check_name,
                    "fail",
                    total,
                    missing,
                    source_table=name,
                    error_message=str(exc),
                )
            )

    # 3. Exact Decimal scale & range checks (no float allowed)
    for series, table_name, col_label, check_name in [
        (items["price"], "order_items", "order_items.price", "order_items_price_decimal"),
        (
            items["freight_value"],
            "order_items",
            "order_items.freight_value",
            "order_items_freight_decimal",
        ),
        (
            payments["payment_value"],
            "order_payments",
            "order_payments.payment_value",
            "order_payments_value_decimal",
        ),
    ]:
        total = len(series)
        try:
            require_decimal_amount(series, col_label)
            report.checks.append(CheckResult(check_name, "pass", total, 0, source_table=table_name))
        except ValueError as exc:
            bad = sum(1 for v in series if not is_valid_decimal_money(v))
            report.checks.append(
                CheckResult(
                    check_name,
                    "fail",
                    total,
                    max(bad, 1),
                    source_table=table_name,
                    error_message=str(exc),
                )
            )

    # 4. Integer sequence/installment range checks
    for series, table_name, minimum, col_label, check_name in [
        (
            items["order_item_id"],
            "order_items",
            1,
            "order_items.order_item_id",
            "order_item_id_int",
        ),
        (
            payments["payment_sequential"],
            "order_payments",
            1,
            "order_payments.payment_sequential",
            "payment_sequential_int",
        ),
        (
            payments["payment_installments"],
            "order_payments",
            0,
            "order_payments.payment_installments",
            "payment_installments_int",
        ),
    ]:
        total = len(series)
        try:
            require_integer_range(series, col_label, minimum=minimum)
            report.checks.append(CheckResult(check_name, "pass", total, 0, source_table=table_name))
        except ValueError as exc:
            report.checks.append(
                CheckResult(
                    check_name,
                    "fail",
                    total,
                    1,
                    source_table=table_name,
                    error_message=str(exc),
                )
            )

    # 5. Order status & purchase timestamp completeness
    total_orders = len(orders)
    invalid_status = ~orders["order_status"].isin(VALID_ORDER_STATUSES)
    if invalid_status.any():
        report.checks.append(
            CheckResult(
                "orders_valid_status",
                "fail",
                total_orders,
                int(invalid_status.sum()),
                source_table="orders",
                error_message="orders: unexpected order_status values",
            )
        )
    else:
        report.checks.append(
            CheckResult("orders_valid_status", "pass", total_orders, 0, source_table="orders")
        )

    invalid_purchase_ts = orders["order_purchase_timestamp"].isna()
    if invalid_purchase_ts.any():
        report.checks.append(
            CheckResult(
                "orders_purchase_timestamp_not_null",
                "fail",
                total_orders,
                int(invalid_purchase_ts.sum()),
                source_table="orders",
                error_message="orders: null order_purchase_timestamp",
            )
        )
    else:
        report.checks.append(
            CheckResult(
                "orders_purchase_timestamp_not_null", "pass", total_orders, 0, source_table="orders"
            )
        )

    # 6. Order lifecycle timestamp ordering
    inverted = has_inverted_lifecycle_timestamps(
        orders["order_purchase_timestamp"],
        orders["order_approved_at"],
        orders["order_delivered_carrier_date"],
        orders["order_delivered_customer_date"],
    )
    if inverted.any():
        report.checks.append(
            CheckResult(
                "orders_lifecycle_timestamps",
                "fail",
                total_orders,
                int(inverted.sum()),
                source_table="orders",
                error_message="orders: inverted lifecycle timestamps detected",
            )
        )
    else:
        report.checks.append(
            CheckResult(
                "orders_lifecycle_timestamps", "pass", total_orders, 0, source_table="orders"
            )
        )

    # 7. Payment-to-order amount reconciliation (for orders with both items & payments in batch)
    common_orders = set(items["order_id"]) & set(payments["order_id"])
    mismatched_count = 0
    if common_orders:
        item_totals: dict[str, Decimal] = {}
        for oid, price, freight in zip(
            items["order_id"], items["price"], items["freight_value"], strict=True
        ):
            if oid in common_orders and isinstance(price, Decimal) and isinstance(freight, Decimal):
                item_totals[oid] = item_totals.get(oid, Decimal("0.00")) + price + freight

        pay_totals: dict[str, Decimal] = {}
        for oid, val in zip(payments["order_id"], payments["payment_value"], strict=True):
            if oid in common_orders and isinstance(val, Decimal):
                pay_totals[oid] = pay_totals.get(oid, Decimal("0.00")) + val

        for oid in common_orders:
            if (
                oid in item_totals
                and oid in pay_totals
                and abs(pay_totals[oid] - item_totals[oid]) > payment_tolerance
            ):
                mismatched_count += 1

    if mismatched_count > 0:
        report.checks.append(
            CheckResult(
                "payment_order_reconciliation",
                "fail",
                len(common_orders),
                mismatched_count,
                source_table="order_payments",
                error_message=(
                    f"order_payments: {mismatched_count} orders exceed reconciliation "
                    f"tolerance {payment_tolerance}"
                ),
            )
        )
    else:
        report.checks.append(
            CheckResult(
                "payment_order_reconciliation",
                "pass",
                len(common_orders),
                0,
                source_table="order_payments",
            )
        )

    if raise_on_failure and not report.passed:
        first_err = report.failed_checks[0].error_message or report.failed_checks[0].check_name
        raise ValueError(first_err)

    return report
