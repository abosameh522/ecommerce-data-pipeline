"""Single-pass data validation producing structured check results for DB monitoring."""

from __future__ import annotations

from dataclasses import dataclass, field
from math import isfinite
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single validation rule."""

    check_name: str
    check_status: str  # 'pass', 'fail', or 'warn'
    records_checked: int
    records_failed: int = 0
    error_message: str | None = None
    metadata: dict[str, Any] | None = None


@dataclass
class ValidationReport:
    """Aggregated result of a single-pass validation run."""

    checks: list[CheckResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(c.check_status != "fail" for c in self.checks)

    @property
    def failed_checks(self) -> list[CheckResult]:
        return [c for c in self.checks if c.check_status == "fail"]

    def __bool__(self) -> bool:
        return self.passed


def require_unique(frame: pd.DataFrame, columns: list[str], name: str) -> None:
    if frame[columns].isna().any().any():
        raise ValueError(f"{name}: null primary key in {columns}")
    if frame.duplicated(subset=columns).any():
        raise ValueError(f"{name}: duplicate primary key in {columns}")


def require_references(
    frame: pd.DataFrame,
    column: str,
    parent: pd.DataFrame,
    parent_column: str,
    name: str,
) -> None:
    missing = ~frame[column].isin(parent[parent_column])
    if missing.any():
        raise ValueError(f"{name}: {int(missing.sum())} missing {parent_column} references")


def require_amount(series: pd.Series, upper_bound: float, name: str) -> None:
    if not (series.map(isfinite) & series.ge(0) & series.round(2).lt(upper_bound)).all():
        raise ValueError(f"{name}: must be finite, non-negative and fit the database column")


def require_positive_integer(series: pd.Series, name: str) -> None:
    if not (series.ge(1) & series.lt(2**31) & series.mod(1).eq(0)).all():
        raise ValueError(f"{name}: must be a positive PostgreSQL INTEGER")


def require_non_negative_integer(series: pd.Series, name: str) -> None:
    if not (series.ge(0) & series.lt(2**31) & series.mod(1).eq(0)).all():
        raise ValueError(f"{name}: must be a non-negative PostgreSQL INTEGER")


def validate(
    clean: dict[str, pd.DataFrame],
    *,
    raise_on_failure: bool = True,
) -> ValidationReport:
    """Run all schema, referential-integrity, range, and arithmetic checks once.

    Returns a ValidationReport (truthy when passed) whose CheckResult entries
    can be persisted directly by QualityMonitor without re-running any checks.
    """
    report = ValidationReport()

    customers = clean["customers"]
    products = clean["products"]
    orders = clean["orders"]
    items = clean["items"]
    payments = clean["payments"]
    dates = clean["dates"]

    # 1. Primary key uniqueness checks
    for frame, columns, name, check_name in [
        (customers, ["customer_id"], "customers", "customers_unique_id"),
        (products, ["product_id"], "products", "products_unique_id"),
        (orders, ["order_id"], "orders", "orders_unique_id"),
        (items, ["order_id", "order_item_id"], "items", "items_unique_composite"),
        (payments, ["order_id", "payment_sequential"], "payments", "payments_unique_composite"),
        (dates, ["date_key"], "dates", "dates_unique_key"),
    ]:
        total = len(frame)
        try:
            require_unique(frame, columns, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0))
        except ValueError as exc:
            null_cnt = int(frame[columns].isna().any(axis=1).sum())
            dup_cnt = int(frame.duplicated(subset=columns).sum())
            report.checks.append(
                CheckResult(check_name, "fail", total, max(null_cnt + dup_cnt, 1), str(exc))
            )

    # 2. Referential integrity checks
    for frame, column, parent, parent_column, name, check_name in [
        (orders, "customer_id", customers, "customer_id", "orders", "orders_customer_fk"),
        (items, "order_id", orders, "order_id", "items", "items_order_fk"),
        (items, "product_id", products, "product_id", "items", "items_product_fk"),
        (payments, "order_id", orders, "order_id", "payments", "payments_order_fk"),
        (orders, "date_key", dates, "date_key", "orders", "orders_date_fk"),
    ]:
        total = len(frame)
        try:
            require_references(frame, column, parent, parent_column, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0))
        except ValueError as exc:
            missing = int((~frame[column].isin(parent[parent_column])).sum())
            report.checks.append(CheckResult(check_name, "fail", total, missing, str(exc)))

    # 3. Monetary range checks
    amount_checks = [
        (items["unit_price"], 10**10, "items.unit_price", "items_unit_price_range"),
        (items["total_amount"], 10**12, "items.total_amount", "items_total_amount_range"),
        (payments["payment_amount"], 10**12, "payments.payment_amount", "payments_amount_range"),
    ]
    if "freight_value" in items.columns:
        amount_checks.append(
            (items["freight_value"], 10**10, "items.freight_value", "items_freight_value_range")
        )
    for series, upper, name, check_name in amount_checks:
        total = len(series)
        try:
            require_amount(series, upper, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0))
        except ValueError as exc:
            bad = int((~(series.map(isfinite) & series.ge(0) & series.round(2).lt(upper))).sum())
            report.checks.append(CheckResult(check_name, "fail", total, max(bad, 1), str(exc)))

    # 4. Positive integer checks
    for series, name, check_name in [
        (items["order_item_id"], "items.order_item_id", "items_order_item_id_integer"),
        (items["quantity"], "items.quantity", "items_quantity_integer"),
        (payments["payment_sequential"], "payments.payment_sequential", "payments_sequential_integer"),
    ]:
        total = len(series)
        try:
            require_positive_integer(series, name)
            report.checks.append(CheckResult(check_name, "pass", total, 0))
        except ValueError as exc:
            bad = int((~(series.ge(1) & series.lt(2**31) & series.mod(1).eq(0))).sum())
            report.checks.append(CheckResult(check_name, "fail", total, max(bad, 1), str(exc)))

    if "payment_installments" in payments.columns:
        series = payments["payment_installments"]
        total = len(series)
        try:
            require_non_negative_integer(series, "payments.payment_installments")
            report.checks.append(CheckResult("payments_installments_integer", "pass", total, 0))
        except ValueError as exc:
            bad = int((~(series.ge(0) & series.lt(2**31) & series.mod(1).eq(0))).sum())
            report.checks.append(
                CheckResult("payments_installments_integer", "fail", total, max(bad, 1), str(exc))
            )

    # 5. Arithmetic consistency: total_amount == quantity * unit_price
    total = len(items)
    mismatches = ~items["total_amount"].round(2).eq((items["quantity"] * items["unit_price"]).round(2))
    if mismatches.any():
        report.checks.append(
            CheckResult(
                "items_amount_arithmetic",
                "fail",
                total,
                int(mismatches.sum()),
                "items: total_amount does not match quantity times unit_price",
            )
        )
    else:
        report.checks.append(CheckResult("items_amount_arithmetic", "pass", total, 0))

    # 6. Order purchase_date completeness
    total = len(orders)
    invalid_dates = orders["purchase_date"].isna()
    if invalid_dates.any():
        report.checks.append(
            CheckResult(
                "orders_purchase_date_valid",
                "fail",
                total,
                int(invalid_dates.sum()),
                "orders: invalid purchase_date",
            )
        )
    else:
        report.checks.append(CheckResult("orders_purchase_date_valid", "pass", total, 0))

    if raise_on_failure and not report.passed:
        first_err = report.failed_checks[0].error_message or report.failed_checks[0].check_name
        raise ValueError(first_err)

    return report
