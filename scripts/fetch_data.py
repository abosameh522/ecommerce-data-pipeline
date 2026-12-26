#!/usr/bin/env python3
"""Acquire real 7-file Olist CSVs, slice into daily landing partitions, or generate fixtures.

Modes:
  --mode download      Download all 7 real Olist CSVs from HuggingFace (includes sellers).
  --mode synthetic     Generate scaled 7-table synthetic Olist-schema CSVs.
  --mode daily-slices  Slice a 7-file Olist directory into data/landing/ds=YYYY-MM-DD/ drops.
  --mode e2e-fixture   Generate deterministic Day 1 + Day 2 multi-month fixtures with late
                       status updates, SCD2 relocations, and intentional corrupt rows.
"""

from __future__ import annotations

import argparse
import json
import urllib.request
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

HF_BASE_URL = "https://huggingface.co/datasets/bulutttt/olist-raw-data/resolve/main"
OLIST_FILES = (
    "olist_customers_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_products_dataset.csv",
    "product_category_name_translation.csv",
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
)

STATES = ("SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "ES")
STATE_PROBS = (0.42, 0.13, 0.12, 0.06, 0.06, 0.05, 0.05, 0.04, 0.04, 0.03)
STATE_BASE_DELIVERY_DAYS = {
    "SP": 8.0,
    "RJ": 14.0,
    "MG": 11.5,
    "RS": 14.5,
    "PR": 11.0,
    "SC": 13.5,
    "BA": 18.0,
    "DF": 12.0,
    "GO": 14.0,
    "ES": 15.0,
}
CITIES = (
    "sao paulo",
    "rio de janeiro",
    "belo horizonte",
    "porto alegre",
    "curitiba",
    "florianopolis",
    "salvador",
    "brasilia",
    "goiania",
    "vitoria",
)
ZIPS = (
    "01310",
    "20040",
    "30130",
    "90010",
    "80010",
    "88010",
    "40010",
    "70040",
    "74003",
    "29010",
)
CATEGORIES = (
    ("cama_mesa_banho", "bed_bath_table"),
    ("beleza_saude", "health_beauty"),
    ("esporte_lazer", "sports_leisure"),
    ("informatica_acessorios", "computers_accessories"),
    ("moveis_decoracao", "furniture_decor"),
    ("utilidades_domesticas", "housewares"),
    ("relogios_presentes", "watches_gifts"),
    ("telefonia", "telephony"),
    ("automotivo", "auto"),
    ("brinquedos", "toys"),
)
PAYMENT_TYPES = ("credit_card", "boleto", "voucher", "debit_card")


def _cents_to_str(cents: int) -> str:
    return f"{Decimal(cents) / Decimal(100):.2f}"


def _format_ts(ts: datetime | None) -> str:
    return "" if ts is None else ts.strftime("%Y-%m-%d %H:%M:%S")


def download_olist_csvs(
    output_dir: Path,
    *,
    force: bool = False,
    base_url: str = HF_BASE_URL,
) -> dict[str, int]:
    """Download all 7 real Olist CSV files from HuggingFace into output_dir."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    for fname in OLIST_FILES:
        dest = output_dir / fname
        if force or not dest.is_file() or dest.stat().st_size == 0:
            url = f"{base_url}/{fname}"
            req = urllib.request.Request(url, headers={"User-Agent": "ecommerce-data-pipeline/3.0"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                dest.write_bytes(resp.read())
        with dest.open("rb") as fh:
            line_count = sum(1 for _ in fh) - 1
        counts[fname] = max(line_count, 0)
    return counts


def generate_olist_csvs(
    output_dir: Path,
    n_orders: int = 100_000,
    seed: int = 42,
    dirty_rate: float = 0.0,
) -> dict[str, int]:
    """Generate 7 referentially consistent Olist-schema CSV files with exact Decimal amounts."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # 1. Category translations
    cat_df = pd.DataFrame(
        CATEGORIES, columns=["product_category_name", "product_category_name_english"]
    )

    # 2. Sellers
    n_sellers = max(50, min(500, n_orders // 20))
    seller_ids = np.array([f"e{i:031x}" for i in range(1, n_sellers + 1)])
    s_state_idx = rng.choice(len(STATES), size=n_sellers, p=STATE_PROBS)
    sellers_df = pd.DataFrame(
        {
            "seller_id": seller_ids,
            "seller_zip_code_prefix": [ZIPS[i] for i in s_state_idx],
            "seller_city": [CITIES[i] for i in s_state_idx],
            "seller_state": [STATES[i] for i in s_state_idx],
        }
    )

    # 3. Products
    n_products = max(100, n_orders // 20)
    prod_ids = np.array([f"a{i:031x}" for i in range(1, n_products + 1)])
    prod_cats = rng.choice([c[0] for c in CATEGORIES], size=n_products)
    prod_df = pd.DataFrame(
        {
            "product_id": prod_ids,
            "product_category_name": prod_cats,
            "product_name_lenght": rng.integers(20, 65, size=n_products),
            "product_description_lenght": rng.integers(120, 900, size=n_products),
            "product_photos_qty": rng.integers(1, 6, size=n_products),
            "product_weight_g": rng.integers(100, 12_000, size=n_products),
            "product_length_cm": rng.integers(10, 80, size=n_products),
            "product_height_cm": rng.integers(5, 50, size=n_products),
            "product_width_cm": rng.integers(10, 60, size=n_products),
        }
    )

    # 4. Customers (~12% repeat customer_unique_id)
    cust_ids = np.array([f"b{i:031x}" for i in range(1, n_orders + 1)])
    n_unique = max(1, int(n_orders * 0.88))
    unique_ids = np.array([f"c{int(i):031x}" for i in rng.integers(1, n_unique + 1, size=n_orders)])
    state_idx = rng.choice(len(STATES), size=n_orders, p=STATE_PROBS)
    state_arr = np.array([STATES[i] for i in state_idx])
    city_arr = np.array([CITIES[i] for i in state_idx])
    zip_arr = np.array([ZIPS[i] for i in state_idx])
    cust_df = pd.DataFrame(
        {
            "customer_id": cust_ids,
            "customer_unique_id": unique_ids,
            "customer_zip_code_prefix": zip_arr,
            "customer_city": city_arr,
            "customer_state": state_arr,
        }
    )

    # 5. Orders with full lifecycle timestamps
    order_ids = np.array([f"d{i:031x}" for i in range(1, n_orders + 1)])
    start_ts = int(pd.Timestamp("2023-01-01").value // 10**9)
    end_ts = int(pd.Timestamp("2024-06-30").value // 10**9)
    purchase_epochs = rng.integers(start_ts, end_ts, size=n_orders)
    approved_offsets = rng.integers(60, 48 * 3600, size=n_orders)
    carrier_offsets = approved_offsets + rng.integers(3600, 4 * 86400, size=n_orders)

    base_days = np.array([STATE_BASE_DELIVERY_DAYS[s] for s in state_arr])
    estimated_days = np.round(base_days + rng.uniform(5.0, 14.0, size=n_orders), 1)
    actual_days = np.clip(base_days + rng.normal(loc=0.0, scale=4.0, size=n_orders), 2.0, 55.0)
    late_mask = rng.random(n_orders) < 0.08
    actual_days = np.where(
        late_mask,
        estimated_days + rng.uniform(1.0, 10.0, size=n_orders),
        np.minimum(actual_days, estimated_days - 0.5),
    )
    delivered_offsets = np.maximum(
        carrier_offsets + 3600,
        (actual_days * 86400).astype(np.int64),
    )
    estimated_offsets = (estimated_days * 86400).astype(np.int64)

    statuses = rng.choice(
        ["delivered", "shipped", "processing", "approved", "canceled", "unavailable"],
        size=n_orders,
        p=[0.90, 0.03, 0.02, 0.01, 0.02, 0.02],
    )

    purchase_str = pd.to_datetime(purchase_epochs, unit="s").strftime("%Y-%m-%d %H:%M:%S")
    approved_str = np.where(
        np.isin(statuses, ["delivered", "shipped", "processing", "approved"]),
        pd.to_datetime(purchase_epochs + approved_offsets, unit="s").strftime("%Y-%m-%d %H:%M:%S"),
        "",
    )
    carrier_str = np.where(
        np.isin(statuses, ["delivered", "shipped"]),
        pd.to_datetime(purchase_epochs + carrier_offsets, unit="s").strftime("%Y-%m-%d %H:%M:%S"),
        "",
    )
    delivered_str = np.where(
        statuses == "delivered",
        pd.to_datetime(purchase_epochs + delivered_offsets, unit="s").strftime("%Y-%m-%d %H:%M:%S"),
        "",
    )
    estimated_str = pd.to_datetime(purchase_epochs + estimated_offsets, unit="s").strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    orders_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": cust_ids,
            "order_status": statuses,
            "order_purchase_timestamp": purchase_str,
            "order_approved_at": approved_str,
            "order_delivered_carrier_date": carrier_str,
            "order_delivered_customer_date": delivered_str,
            "order_estimated_delivery_date": estimated_str,
        }
    )

    # 6. Order items (integer-cent pricing for exact Decimal sums)
    basket_sizes = rng.choice([1, 2, 3, 4], size=n_orders, p=[0.80, 0.13, 0.05, 0.02])
    total_items = int(basket_sizes.sum())
    item_order_ids = np.repeat(order_ids, basket_sizes)
    item_purchase_epochs = np.repeat(purchase_epochs, basket_sizes)
    order_item_seq = np.concatenate([np.arange(1, k + 1, dtype=np.int32) for k in basket_sizes])
    price_cents = rng.integers(990, 85_000, size=total_items, dtype=np.int64)
    freight_cents = rng.integers(800, 4_500, size=total_items, dtype=np.int64)
    ship_limit_str = pd.to_datetime(item_purchase_epochs + 5 * 86400, unit="s").strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    items_df = pd.DataFrame(
        {
            "order_id": item_order_ids,
            "order_item_id": order_item_seq,
            "product_id": rng.choice(prod_ids, size=total_items),
            "seller_id": rng.choice(seller_ids, size=total_items),
            "shipping_limit_date": ship_limit_str,
            "price": [_cents_to_str(int(c)) for c in price_cents],
            "freight_value": [_cents_to_str(int(c)) for c in freight_cents],
        }
    )

    # 7. Order payments (exact cent split summing to order gross total)
    order_gross_cents = (
        pd.DataFrame({"order_id": item_order_ids, "gross_cents": price_cents + freight_cents})
        .groupby("order_id", sort=False)["gross_cents"]
        .sum()
        .reindex(order_ids)
        .to_numpy(dtype=np.int64)
    )
    is_split = rng.random(n_orders) < 0.08
    primary_types = rng.choice(PAYMENT_TYPES, size=n_orders, p=[0.74, 0.19, 0.05, 0.02])
    primary_installments = np.where(
        primary_types == "credit_card", rng.integers(1, 11, size=n_orders), 1
    )
    primary_cents = np.where(is_split, (order_gross_cents * 70) // 100, order_gross_cents).astype(
        np.int64
    )
    secondary_cents = (order_gross_cents - primary_cents).astype(np.int64)

    pay_primary = pd.DataFrame(
        {
            "order_id": order_ids,
            "payment_sequential": 1,
            "payment_type": primary_types,
            "payment_installments": primary_installments,
            "payment_value": [_cents_to_str(int(c)) for c in primary_cents],
        }
    )
    split_idx = np.where(is_split)[0]
    pay_secondary = pd.DataFrame(
        {
            "order_id": order_ids[split_idx],
            "payment_sequential": 2,
            "payment_type": "voucher",
            "payment_installments": 1,
            "payment_value": [_cents_to_str(int(c)) for c in secondary_cents[split_idx]],
        }
    )
    payments_df = pd.concat([pay_primary, pay_secondary], ignore_index=True)

    # Optional dirty rows for quarantine testing
    if dirty_rate > 0:
        n_dirty = max(1, int(n_orders * dirty_rate))
        bad_items = pd.DataFrame(
            {
                "order_id": order_ids[:n_dirty],
                "order_item_id": 99,
                "product_id": prod_ids[0],
                "seller_id": seller_ids[0],
                "shipping_limit_date": "2024-01-10 10:00:00",
                "price": "-25.00",
                "freight_value": "10.00",
            }
        )
        bad_orders = pd.DataFrame(
            {
                "order_id": [f"bad_order_{i}" for i in range(n_dirty)],
                "customer_id": cust_ids[:n_dirty],
                "order_status": "delivered",
                "order_purchase_timestamp": "not-a-timestamp",
                "order_approved_at": "",
                "order_delivered_carrier_date": "",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": "",
            }
        )
        items_df = pd.concat([items_df, bad_items], ignore_index=True)
        orders_df = pd.concat([orders_df, bad_orders], ignore_index=True)

    files = {
        "olist_customers_dataset.csv": cust_df,
        "olist_sellers_dataset.csv": sellers_df,
        "olist_products_dataset.csv": prod_df,
        "product_category_name_translation.csv": cat_df,
        "olist_orders_dataset.csv": orders_df,
        "olist_order_items_dataset.csv": items_df,
        "olist_order_payments_dataset.csv": payments_df,
    }
    counts: dict[str, int] = {}
    for fname, frame in files.items():
        frame.to_csv(output_dir / fname, index=False)
        counts[fname] = len(frame)
    return counts


def slice_daily_landing(
    input_dir: Path,
    output_dir: Path,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    max_days: int | None = None,
) -> dict[str, int]:
    """Slice a 7-file Olist directory into ds=YYYY-MM-DD daily landing partitions."""
    input_dir = Path(input_dir)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    frames = {
        fname: pd.read_csv(
            input_dir / fname, dtype=str, encoding="utf-8-sig", keep_default_na=False
        )
        for fname in OLIST_FILES
    }
    orders = frames["olist_orders_dataset.csv"]
    parsed_dates = pd.to_datetime(orders["order_purchase_timestamp"], errors="coerce")
    valid_mask = parsed_dates.notna()
    orders = orders.loc[valid_mask].copy()
    orders["_ds"] = parsed_dates.loc[valid_mask].dt.strftime("%Y-%m-%d")

    unique_days = sorted(orders["_ds"].unique())
    if start_date:
        unique_days = [d for d in unique_days if d >= start_date]
    if end_date:
        unique_days = [d for d in unique_days if d <= end_date]
    if max_days is not None:
        unique_days = unique_days[:max_days]

    items_all = frames["olist_order_items_dataset.csv"]
    payments_all = frames["olist_order_payments_dataset.csv"]
    customers_all = frames["olist_customers_dataset.csv"]
    sellers_all = frames["olist_sellers_dataset.csv"]
    products_all = frames["olist_products_dataset.csv"]
    categories_all = frames["product_category_name_translation.csv"]

    orders_by_day = {day: grp.drop(columns="_ds") for day, grp in orders.groupby("_ds")}
    counts: dict[str, int] = {}

    for day in unique_days:
        day_dir = output_dir / f"ds={day}"
        day_dir.mkdir(parents=True, exist_ok=True)

        day_orders = orders_by_day[day]
        order_id_set = set(day_orders["order_id"])
        customer_id_set = set(day_orders["customer_id"])

        day_items = items_all.loc[items_all["order_id"].isin(order_id_set)]
        day_payments = payments_all.loc[payments_all["order_id"].isin(order_id_set)]
        seller_id_set = set(day_items["seller_id"])
        product_id_set = set(day_items["product_id"])

        day_customers = customers_all.loc[customers_all["customer_id"].isin(customer_id_set)]
        day_sellers = sellers_all.loc[sellers_all["seller_id"].isin(seller_id_set)]
        day_products = products_all.loc[products_all["product_id"].isin(product_id_set)]

        out_map = {
            "olist_customers_dataset.csv": day_customers,
            "olist_sellers_dataset.csv": day_sellers,
            "olist_products_dataset.csv": day_products,
            "product_category_name_translation.csv": categories_all,
            "olist_orders_dataset.csv": day_orders,
            "olist_order_items_dataset.csv": day_items,
            "olist_order_payments_dataset.csv": day_payments,
        }
        for fname, frame in out_map.items():
            frame.to_csv(day_dir / fname, index=False)
        counts[day] = len(day_orders)

    return counts


def _hex_id(prefix: str, number: int) -> str:
    return f"{prefix}{number:031x}"


def generate_e2e_fixture(
    output_dir: Path,
    *,
    day1_date: str = "2024-06-01",
    day2_date: str = "2024-06-02",
    orders_per_month: int = 30,
) -> dict[str, Any]:
    """Generate deterministic Day 1 + Day 2 multi-month landing fixtures for E2E verification.

    Day 1 spans 6 months (2024-01 through 2024-06) with clean orders in multiple lifecycle
    states. Day 2 adds new orders, late status updates (shipped->delivered, approved->canceled),
    SCD Type 2 relocations for 2 customers and 2 sellers, unchanged re-delivered entities, and
    intentional corrupt records exercising quarantine reason codes.
    """
    output_dir = Path(output_dir)
    day1_dir = output_dir / f"ds={day1_date}"
    day2_dir = output_dir / f"ds={day2_date}"
    day1_dir.mkdir(parents=True, exist_ok=True)
    day2_dir.mkdir(parents=True, exist_ok=True)

    categories_df = pd.DataFrame(
        CATEGORIES, columns=["product_category_name", "product_category_name_english"]
    )

    n_sellers = 12
    sellers_rows = [
        {
            "seller_id": _hex_id("e", i),
            "seller_zip_code_prefix": ZIPS[i % len(ZIPS)],
            "seller_city": CITIES[i % len(CITIES)],
            "seller_state": STATES[i % len(STATES)],
        }
        for i in range(1, n_sellers + 1)
    ]
    day1_sellers = pd.DataFrame(sellers_rows)

    n_products = 24
    products_df = pd.DataFrame(
        [
            {
                "product_id": _hex_id("a", i),
                "product_category_name": CATEGORIES[i % len(CATEGORIES)][0],
                "product_name_lenght": 35 + (i % 20),
                "product_description_lenght": 250 + (i * 10),
                "product_photos_qty": (i % 5) + 1,
                "product_weight_g": 400 + (i * 120),
                "product_length_cm": 20 + (i % 15),
                "product_height_cm": 10 + (i % 10),
                "product_width_cm": 15 + (i % 12),
            }
            for i in range(1, n_products + 1)
        ]
    )

    n_customers = 40
    customers_rows = [
        {
            "customer_id": _hex_id("b", i),
            "customer_unique_id": _hex_id("c", ((i - 1) % 32) + 1),
            "customer_zip_code_prefix": ZIPS[i % len(ZIPS)],
            "customer_city": CITIES[i % len(CITIES)],
            "customer_state": STATES[i % len(STATES)],
        }
        for i in range(1, n_customers + 1)
    ]
    day1_customers = pd.DataFrame(customers_rows)

    # Multi-month orders (2024-01 through 2024-06)
    day1_orders_rows: list[dict[str, Any]] = []
    day1_items_rows: list[dict[str, Any]] = []
    day1_payments_rows: list[dict[str, Any]] = []
    late_shipped_ids: list[str] = []
    late_approved_ids: list[str] = []
    late_order_meta: dict[str, dict[str, Any]] = {}

    order_num = 1
    for month in range(1, 7):
        for slot in range(1, orders_per_month + 1):
            oid = _hex_id("d", order_num)
            cid = _hex_id("b", ((order_num - 1) % n_customers) + 1)
            day_of_month = 1 if month == 6 and slot <= 6 else ((slot - 1) % 26) + 1
            purchase_dt = datetime(2024, month, day_of_month, 9 + (slot % 10), 15, 0)
            approved_dt = purchase_dt + timedelta(hours=2)
            carrier_dt = purchase_dt + timedelta(days=2)
            est_dt = purchase_dt + timedelta(days=12)
            delivered_dt = (
                purchase_dt + timedelta(days=15)
                if slot % 8 == 0
                else purchase_dt + timedelta(days=8)
            )

            status = "delivered"
            if month == 6 and slot in (1, 2):
                status = "shipped"
                late_shipped_ids.append(oid)
                late_order_meta[oid] = {
                    "customer_id": cid,
                    "purchase_dt": purchase_dt,
                    "approved_dt": approved_dt,
                    "carrier_dt": carrier_dt,
                    "est_dt": est_dt,
                }
            elif month == 6 and slot in (3, 4):
                status = "approved"
                late_approved_ids.append(oid)
                late_order_meta[oid] = {
                    "customer_id": cid,
                    "purchase_dt": purchase_dt,
                    "approved_dt": approved_dt,
                    "carrier_dt": None,
                    "est_dt": est_dt,
                }
            elif slot == orders_per_month:
                status = "canceled"
            elif slot == orders_per_month - 1:
                status = "unavailable"
            elif slot == orders_per_month - 2:
                status = "processing"

            day1_orders_rows.append(
                {
                    "order_id": oid,
                    "customer_id": cid,
                    "order_status": status,
                    "order_purchase_timestamp": _format_ts(purchase_dt),
                    "order_approved_at": _format_ts(
                        approved_dt if status not in ("canceled", "unavailable") else None
                    ),
                    "order_delivered_carrier_date": _format_ts(
                        carrier_dt if status in ("delivered", "shipped") else None
                    ),
                    "order_delivered_customer_date": _format_ts(
                        delivered_dt if status == "delivered" else None
                    ),
                    "order_estimated_delivery_date": _format_ts(est_dt),
                }
            )

            n_items = 2 if slot % 5 == 0 else 1
            gross_cents = 0
            for item_seq in range(1, n_items + 1):
                p_cents = 5000 + ((order_num * 137 + item_seq * 250) % 25000)
                f_cents = 1200 + ((order_num * 31) % 1800)
                gross_cents += p_cents + f_cents
                day1_items_rows.append(
                    {
                        "order_id": oid,
                        "order_item_id": item_seq,
                        "product_id": _hex_id("a", ((order_num + item_seq) % n_products) + 1),
                        "seller_id": _hex_id("e", ((order_num + item_seq) % n_sellers) + 1),
                        "shipping_limit_date": _format_ts(purchase_dt + timedelta(days=5)),
                        "price": _cents_to_str(p_cents),
                        "freight_value": _cents_to_str(f_cents),
                    }
                )

            if slot % 7 == 0:
                first_cents = (gross_cents * 60) // 100
                second_cents = gross_cents - first_cents
                day1_payments_rows.append(
                    {
                        "order_id": oid,
                        "payment_sequential": 1,
                        "payment_type": "credit_card",
                        "payment_installments": 3,
                        "payment_value": _cents_to_str(first_cents),
                    }
                )
                day1_payments_rows.append(
                    {
                        "order_id": oid,
                        "payment_sequential": 2,
                        "payment_type": "voucher",
                        "payment_installments": 1,
                        "payment_value": _cents_to_str(second_cents),
                    }
                )
            else:
                day1_payments_rows.append(
                    {
                        "order_id": oid,
                        "payment_sequential": 1,
                        "payment_type": PAYMENT_TYPES[order_num % len(PAYMENT_TYPES)],
                        "payment_installments": 2 if order_num % 4 == 0 else 1,
                        "payment_value": _cents_to_str(gross_cents),
                    }
                )
            order_num += 1

    day1_files = {
        "olist_customers_dataset.csv": day1_customers,
        "olist_sellers_dataset.csv": day1_sellers,
        "olist_products_dataset.csv": products_df,
        "product_category_name_translation.csv": categories_df,
        "olist_orders_dataset.csv": pd.DataFrame(day1_orders_rows),
        "olist_order_items_dataset.csv": pd.DataFrame(day1_items_rows),
        "olist_order_payments_dataset.csv": pd.DataFrame(day1_payments_rows),
    }
    for fname, frame in day1_files.items():
        frame.to_csv(day1_dir / fname, index=False)

    # Day 2: relocations, unchanged repeats, late status updates, new orders, and corrupt rows
    relocated_customers = [_hex_id("b", 1), _hex_id("b", 2)]
    unchanged_customers = [_hex_id("b", 3), _hex_id("b", 4)]
    relocated_sellers = [_hex_id("e", 1), _hex_id("e", 2)]
    unchanged_sellers = [_hex_id("e", 3), _hex_id("e", 4)]

    day2_cust_rows = [
        {
            "customer_id": relocated_customers[0],
            "customer_unique_id": customers_rows[0]["customer_unique_id"],
            "customer_zip_code_prefix": "30140",
            "customer_city": "belo horizonte",
            "customer_state": "MG",
        },
        {
            "customer_id": relocated_customers[1],
            "customer_unique_id": customers_rows[1]["customer_unique_id"],
            "customer_zip_code_prefix": "80020",
            "customer_city": "curitiba",
            "customer_state": "PR",
        },
        customers_rows[2],
        customers_rows[3],
    ]
    day2_seller_rows = [
        {
            "seller_id": relocated_sellers[0],
            "seller_zip_code_prefix": "20050",
            "seller_city": "rio de janeiro",
            "seller_state": "RJ",
        },
        {
            "seller_id": relocated_sellers[1],
            "seller_zip_code_prefix": "90020",
            "seller_city": "porto alegre",
            "seller_state": "RS",
        },
        sellers_rows[2],
        sellers_rows[3],
        # Corrupt seller row -> invalid_seller_id_or_state
        {
            "seller_id": _hex_id("e", 999),
            "seller_zip_code_prefix": "00000",
            "seller_city": "nowhere",
            "seller_state": "ZZZ",
        },
    ]

    day2_orders_rows: list[dict[str, Any]] = []
    day2_items_rows: list[dict[str, Any]] = []
    day2_payments_rows: list[dict[str, Any]] = []

    # Late updates referencing Day 1 customers without re-sending items/payments
    for oid in late_shipped_ids:
        meta = late_order_meta[oid]
        day2_orders_rows.append(
            {
                "order_id": oid,
                "customer_id": meta["customer_id"],
                "order_status": "delivered",
                "order_purchase_timestamp": _format_ts(meta["purchase_dt"]),
                "order_approved_at": _format_ts(meta["approved_dt"]),
                "order_delivered_carrier_date": _format_ts(meta["carrier_dt"]),
                "order_delivered_customer_date": _format_ts(
                    meta["purchase_dt"] + timedelta(days=6)
                ),
                "order_estimated_delivery_date": _format_ts(meta["est_dt"]),
            }
        )
    for oid in late_approved_ids:
        meta = late_order_meta[oid]
        day2_orders_rows.append(
            {
                "order_id": oid,
                "customer_id": meta["customer_id"],
                "order_status": "canceled",
                "order_purchase_timestamp": _format_ts(meta["purchase_dt"]),
                "order_approved_at": _format_ts(meta["approved_dt"]),
                "order_delivered_carrier_date": "",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": _format_ts(meta["est_dt"]),
            }
        )

    # 12 clean new Day 2 orders referencing existing customers/sellers/products
    new_day2_order_ids: list[str] = []
    for k in range(1, 13):
        oid = _hex_id("d", 1000 + k)
        new_day2_order_ids.append(oid)
        cid = _hex_id("b", ((k - 1) % n_customers) + 1)
        pdt = datetime(2024, 6, 2, 10 + (k % 8), 0, 0)
        p_cents = 10000 + k * 500
        f_cents = 1500
        day2_orders_rows.append(
            {
                "order_id": oid,
                "customer_id": cid,
                "order_status": "delivered",
                "order_purchase_timestamp": _format_ts(pdt),
                "order_approved_at": _format_ts(pdt + timedelta(hours=1)),
                "order_delivered_carrier_date": _format_ts(pdt + timedelta(days=1)),
                "order_delivered_customer_date": _format_ts(pdt + timedelta(days=5)),
                "order_estimated_delivery_date": _format_ts(pdt + timedelta(days=10)),
            }
        )
        day2_items_rows.append(
            {
                "order_id": oid,
                "order_item_id": 1,
                "product_id": _hex_id("a", (k % n_products) + 1),
                "seller_id": _hex_id("e", (k % n_sellers) + 1),
                "shipping_limit_date": _format_ts(pdt + timedelta(days=4)),
                "price": _cents_to_str(p_cents),
                "freight_value": _cents_to_str(f_cents),
            }
        )
        day2_payments_rows.append(
            {
                "order_id": oid,
                "payment_sequential": 1,
                "payment_type": "credit_card",
                "payment_installments": 1,
                "payment_value": _cents_to_str(p_cents + f_cents),
            }
        )

    # Intentional corrupt records in Day 2
    inverted_oid = _hex_id("f", 1)
    orphan_cust_oid = _hex_id("f", 2)
    mismatch_oid = _hex_id("f", 3)

    day2_orders_rows.extend(
        [
            # Inverted timestamps -> inverted_order_timestamps
            {
                "order_id": inverted_oid,
                "customer_id": _hex_id("b", 5),
                "order_status": "delivered",
                "order_purchase_timestamp": "2024-06-02 12:00:00",
                "order_approved_at": "2024-06-02 13:00:00",
                "order_delivered_carrier_date": "2024-06-02 14:00:00",
                "order_delivered_customer_date": "2024-06-01 12:00:00",
                "order_estimated_delivery_date": "2024-06-12 12:00:00",
            },
            # Orphan customer FK -> orphan_customer_id
            {
                "order_id": orphan_cust_oid,
                "customer_id": _hex_id("b", 9999),
                "order_status": "processing",
                "order_purchase_timestamp": "2024-06-02 12:00:00",
                "order_approved_at": "2024-06-02 13:00:00",
                "order_delivered_carrier_date": "",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": "2024-06-12 12:00:00",
            },
            # Payment mismatch order (item 100.00 + 10.00 vs payment 90.00) -> 3 quarantined rows
            {
                "order_id": mismatch_oid,
                "customer_id": _hex_id("b", 6),
                "order_status": "delivered",
                "order_purchase_timestamp": "2024-06-02 12:00:00",
                "order_approved_at": "2024-06-02 13:00:00",
                "order_delivered_carrier_date": "2024-06-03 10:00:00",
                "order_delivered_customer_date": "2024-06-06 10:00:00",
                "order_estimated_delivery_date": "2024-06-12 12:00:00",
            },
        ]
    )
    day2_items_rows.extend(
        [
            # Negative price -> invalid_item_fields_or_amount
            {
                "order_id": new_day2_order_ids[0],
                "order_item_id": 99,
                "product_id": _hex_id("a", 1),
                "seller_id": _hex_id("e", 1),
                "shipping_limit_date": "2024-06-06 10:00:00",
                "price": "-25.00",
                "freight_value": "10.00",
            },
            # Orphan product FK -> orphan_item_reference
            {
                "order_id": new_day2_order_ids[1],
                "order_item_id": 98,
                "product_id": _hex_id("a", 9999),
                "seller_id": _hex_id("e", 1),
                "shipping_limit_date": "2024-06-06 10:00:00",
                "price": "15.00",
                "freight_value": "5.00",
            },
            # Mismatched item
            {
                "order_id": mismatch_oid,
                "order_item_id": 1,
                "product_id": _hex_id("a", 2),
                "seller_id": _hex_id("e", 2),
                "shipping_limit_date": "2024-06-06 10:00:00",
                "price": "100.00",
                "freight_value": "10.00",
            },
        ]
    )
    day2_payments_rows.extend(
        [
            # Orphan payment order FK -> orphan_payment_order_id
            {
                "order_id": _hex_id("d", 9999),
                "payment_sequential": 1,
                "payment_type": "boleto",
                "payment_installments": 1,
                "payment_value": "50.00",
            },
            # Mismatched payment
            {
                "order_id": mismatch_oid,
                "payment_sequential": 1,
                "payment_type": "credit_card",
                "payment_installments": 1,
                "payment_value": "90.00",
            },
        ]
    )

    # Empty products/categories CSVs with headers on Day 2 to verify cross-batch FK lookups
    day2_files = {
        "olist_customers_dataset.csv": pd.DataFrame(day2_cust_rows),
        "olist_sellers_dataset.csv": pd.DataFrame(day2_seller_rows),
        "olist_products_dataset.csv": products_df.iloc[0:0],
        "product_category_name_translation.csv": categories_df.iloc[0:0],
        "olist_orders_dataset.csv": pd.DataFrame(day2_orders_rows),
        "olist_order_items_dataset.csv": pd.DataFrame(day2_items_rows),
        "olist_order_payments_dataset.csv": pd.DataFrame(day2_payments_rows),
    }
    for fname, frame in day2_files.items():
        frame.to_csv(day2_dir / fname, index=False)

    manifest: dict[str, Any] = {
        "day1_date": day1_date,
        "day2_date": day2_date,
        "day1_clean_orders": len(day1_orders_rows),
        "day2_new_clean_orders": len(new_day2_order_ids),
        "late_shipped_to_delivered": late_shipped_ids,
        "late_approved_to_canceled": late_approved_ids,
        "relocated_customers": relocated_customers,
        "unchanged_customers": unchanged_customers,
        "relocated_sellers": relocated_sellers,
        "unchanged_sellers": unchanged_sellers,
        "expected_day2_quarantine_reasons": {
            "invalid_seller_id_or_state": 1,
            "inverted_order_timestamps": 1,
            "orphan_customer_id": 1,
            "invalid_item_fields_or_amount": 1,
            "orphan_item_reference": 1,
            "orphan_payment_order_id": 1,
            "payment_order_amount_mismatch": 3,
        },
        "expected_day2_quarantine_total": 9,
    }
    (output_dir / "fixture_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download real 7-file Olist CSVs, slice daily landing drops, or generate fixtures."
    )
    parser.add_argument(
        "--mode",
        choices=("download", "synthetic", "daily-slices", "e2e-fixture"),
        default="download",
        help="Execution mode (default: download).",
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/raw"),
        help="Source directory of 7 Olist CSVs for --mode daily-slices.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw"),
        help="Destination directory.",
    )
    parser.add_argument("--orders", type=int, default=100_000, help="Orders for --mode synthetic.")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed for --mode synthetic.")
    parser.add_argument(
        "--dirty-rate",
        type=float,
        default=0.0,
        help="Fraction of dirty rows injected in --mode synthetic.",
    )
    parser.add_argument("--start-date", default=None, help="Optional YYYY-MM-DD lower bound.")
    parser.add_argument("--end-date", default=None, help="Optional YYYY-MM-DD upper bound.")
    parser.add_argument("--max-days", type=int, default=None, help="Max daily slices to write.")
    parser.add_argument("--day1-date", default="2024-06-01", help="Day 1 date for e2e-fixture.")
    parser.add_argument("--day2-date", default="2024-06-02", help="Day 2 date for e2e-fixture.")
    parser.add_argument(
        "--orders-per-month",
        type=int,
        default=30,
        help="Orders per month in Day 1 e2e-fixture.",
    )
    parser.add_argument(
        "--force", action="store_true", help="Force re-download even if files already exist."
    )
    args = parser.parse_args(argv)

    if args.mode == "download":
        counts = download_olist_csvs(args.output_dir, force=args.force)
        for fname, count in counts.items():
            print(f"Downloaded {fname}: {count:,} rows")
    elif args.mode == "synthetic":
        counts = generate_olist_csvs(
            args.output_dir, n_orders=args.orders, seed=args.seed, dirty_rate=args.dirty_rate
        )
        for fname, count in counts.items():
            print(f"Generated {fname}: {count:,} rows")
    elif args.mode == "daily-slices":
        counts = slice_daily_landing(
            args.input_dir,
            args.output_dir,
            start_date=args.start_date,
            end_date=args.end_date,
            max_days=args.max_days,
        )
        print(f"Wrote {len(counts)} daily landing slices ({sum(counts.values()):,} orders)")
    elif args.mode == "e2e-fixture":
        manifest = generate_e2e_fixture(
            args.output_dir,
            day1_date=args.day1_date,
            day2_date=args.day2_date,
            orders_per_month=args.orders_per_month,
        )
        print(
            f"Generated E2E fixture: Day 1 ({manifest['day1_date']}, "
            f"{manifest['day1_clean_orders']} orders) & Day 2 ({manifest['day2_date']}, "
            f"{manifest['expected_day2_quarantine_total']} corrupt rows)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
