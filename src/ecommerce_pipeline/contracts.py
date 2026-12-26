"""Shared schema contracts, exact Decimal parsing, validators, and audit result types."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

import pandas as pd

MONEY_QUANT = Decimal("0.01")
MONEY_UPPER_BOUND = Decimal("10000000000000000")  # 10^16 exclusive ceiling for NUMERIC(18, 2)
DEFAULT_PAYMENT_TOLERANCE = Decimal("0.05")
PG_INT_MAX = 2**31

HEX_ID_PATTERN = re.compile(r"^[0-9a-f]{32}$")
STATE_CODE_PATTERN = re.compile(r"^[A-Z]{2}$")
ISO_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

VALID_ORDER_STATUSES: frozenset[str] = frozenset(
    {
        "created",
        "approved",
        "invoiced",
        "processing",
        "shipped",
        "delivered",
        "canceled",
        "unavailable",
    }
)

# Quarantine reason codes matching docs/architecture.md
REASON_INVALID_CUSTOMER = "invalid_customer_id_or_state"
REASON_INVALID_SELLER = "invalid_seller_id_or_state"
REASON_MISSING_CATEGORY = "missing_category_translation"
REASON_INVALID_PRODUCT = "invalid_product_fields"
REASON_INVALID_ORDER = "invalid_order_fields_or_timestamp"
REASON_INVERTED_TIMESTAMPS = "inverted_order_timestamps"
REASON_ORPHAN_CUSTOMER = "orphan_customer_id"
REASON_INVALID_ITEM = "invalid_item_fields_or_amount"
REASON_ORPHAN_ITEM_REF = "orphan_item_reference"
REASON_INVALID_PAYMENT = "invalid_payment_fields_or_amount"
REASON_ORPHAN_PAYMENT_ORDER = "orphan_payment_order_id"
REASON_PAYMENT_MISMATCH = "payment_order_amount_mismatch"

RAW_TABLE_MAP: dict[str, tuple[str, str]] = {
    "customers": ("raw", "customers"),
    "sellers": ("raw", "sellers"),
    "categories": ("raw", "category_translations"),
    "products": ("raw", "products"),
    "orders": ("raw", "orders"),
    "order_items": ("raw", "order_items"),
    "order_payments": ("raw", "order_payments"),
}


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single validation or quarantine summary check."""

    check_name: str
    check_status: str  # 'pass', 'fail', or 'warn'
    records_checked: int
    records_failed: int = 0
    source_table: str = "all"
    quarantined_rows: int = 0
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


def normalize_batch_date(value: date | str) -> date:
    """Parse and validate a logical batch_date (YYYY-MM-DD or datetime.date)."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise ValueError(f"Invalid batch_date type: {type(value).__name__}")
    text = value.strip()
    if not ISO_DATE_PATTERN.match(text):
        raise ValueError(f"Invalid batch_date format {value!r}; expected YYYY-MM-DD")
    return date.fromisoformat(text)


def is_blank(value: Any) -> bool:
    """Return True when a scalar value is missing, NaN/NA, or whitespace-only."""
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return isinstance(value, str) and value.strip() == ""


def parse_decimal_money(
    value: Any,
    *,
    upper_bound: Decimal = MONEY_UPPER_BOUND,
) -> Decimal | None:
    """Parse a raw currency value into a non-negative Decimal quantized to 0.01.

    Rejects booleans, raw Python floats (to prevent binary rounding drift),
    non-finite values, negative values, and values >= upper_bound.
    """
    if value is None or isinstance(value, bool | float):
        return None
    if not isinstance(value, Decimal | int | str):
        return None
    try:
        if isinstance(value, Decimal):
            parsed = value
        elif isinstance(value, int):
            parsed = Decimal(value)
        else:
            text = value.strip()
            if not text:
                return None
            parsed = Decimal(text)
    except InvalidOperation:
        return None

    if not parsed.is_finite() or parsed < Decimal("0"):
        return None
    try:
        quantized = parsed.quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return None
    if quantized >= upper_bound:
        return None
    return quantized


def is_valid_decimal_money(
    value: Any,
    *,
    upper_bound: Decimal = MONEY_UPPER_BOUND,
) -> bool:
    """Check that value is already an exact non-negative Decimal quantized to 0.01."""
    if not isinstance(value, Decimal) or not value.is_finite():
        return False
    if value < Decimal("0") or value >= upper_bound:
        return False
    return value == value.quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)


def parse_int_in_range(
    value: Any,
    *,
    minimum: int,
    maximum: int = PG_INT_MAX,
) -> int | None:
    """Parse an integer string/int within [minimum, maximum); reject floats and bools."""
    if value is None or isinstance(value, bool | float):
        return None
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = int(text)
        except ValueError:
            return None
    else:
        return None
    if parsed < minimum or parsed >= maximum:
        return None
    return parsed


def parse_optional_non_negative_int(value: Any) -> tuple[bool, int | None]:
    """Parse an optional non-negative PostgreSQL INTEGER.

    Returns (is_valid, parsed_value). Blank/missing values return (True, None).
    """
    if is_blank(value):
        return (True, None)
    parsed = parse_int_in_range(value, minimum=0)
    if parsed is None:
        return (False, None)
    return (True, parsed)


def valid_id_series(series: pd.Series) -> pd.Series:
    """Validate 32-character lowercase hexadecimal identifiers."""
    if len(series) == 0:
        return pd.Series([], index=series.index, dtype="bool")
    return series.fillna("").astype(str).str.strip().str.fullmatch(r"[0-9a-f]{32}").astype("bool")


def valid_state_series(series: pd.Series) -> pd.Series:
    """Validate 2-letter uppercase Brazilian state codes."""
    if len(series) == 0:
        return pd.Series([], index=series.index, dtype="bool")
    return (
        series.fillna("")
        .astype(str)
        .str.strip()
        .str.upper()
        .str.fullmatch(r"[A-Z]{2}")
        .astype("bool")
    )


def has_inverted_lifecycle_timestamps(
    purchase: pd.Series,
    approved: pd.Series,
    carrier: pd.Series,
    delivered: pd.Series,
) -> pd.Series:
    """Return boolean mask identifying inverted order lifecycle timestamps.

    Checks:
      - purchase <= approved (when approved is present)
      - purchase <= carrier (when carrier is present)
      - carrier <= delivered (when both are present)
      - purchase <= delivered (when delivered is present)
    """
    bad_approved = approved.notna() & purchase.notna() & approved.lt(purchase)
    bad_carrier = carrier.notna() & purchase.notna() & carrier.lt(purchase)
    bad_delivered_vs_carrier = delivered.notna() & carrier.notna() & delivered.lt(carrier)
    bad_delivered_vs_purchase = delivered.notna() & purchase.notna() & delivered.lt(purchase)
    return bad_approved | bad_carrier | bad_delivered_vs_carrier | bad_delivered_vs_purchase
