#!/usr/bin/env python3
"""Acquire real Olist Brazilian E-Commerce CSVs (HuggingFace) or generate scaled synthetic data.

Supports:
  --source olist      Download real Olist CSVs from HuggingFace (`bulutttt/olist-raw-data`).
  --source synthetic  Generate realistic scaled Olist-schema CSVs with multi-item baskets (~20%),
                      split payments (~8%), delivery SLA timestamps, repeat customers, and
                      optional dirty rows (--dirty-rate) for quarantine testing.
"""

from __future__ import annotations

import argparse
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

HF_BASE_URL = "https://huggingface.co/datasets/bulutttt/olist-raw-data/resolve/main"
OLIST_FILES = (
    "olist_customers_dataset.csv",
    "olist_products_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "product_category_name_translation.csv",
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


def download_olist_csvs(
    output_dir: Path,
    *,
    force: bool = False,
    base_url: str = HF_BASE_URL,
) -> dict[str, int]:
    """Download the 6 real Olist CSV files from HuggingFace into output_dir."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    for fname in OLIST_FILES:
        dest = output_dir / fname
        if force or not dest.is_file() or dest.stat().st_size == 0:
            url = f"{base_url}/{fname}"
            req = urllib.request.Request(url, headers={"User-Agent": "ecommerce-data-pipeline/2.0"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                dest.write_bytes(resp.read())
        # Count lines excluding header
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
    """Generate 6 realistic, referentially consistent Olist-schema CSV files.

    Includes:
    - ~20% multi-item baskets (2-4 items per order, order_item_id = 1..k)
    - ~8% split payments (payment_sequential = 1, 2) summing to order gross total
    - Delivery SLA timestamps (estimated vs actual delivered, ~8% late deliveries)
    - Repeat customer_unique_ids (~12% repeat customers across multiple orders)
    - Optional dirty rows (--dirty-rate > 0) for quarantine sink verification
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # 1. Category translations
    cat_df = pd.DataFrame(
        CATEGORIES, columns=["product_category_name", "product_category_name_english"]
    )

    # 2. Products (5% of order count, min 500 SKUs)
    n_products = max(500, n_orders // 20)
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
        }
    )

    # 3. Customers (1 customer_id per order, ~12% repeat customer_unique_id)
    cust_ids = np.array([f"b{i:031x}" for i in range(1, n_orders + 1)])
    n_unique = max(1, int(n_orders * 0.88))
    unique_ids = np.array(
        [f"c{int(i):031x}" for i in rng.integers(1, n_unique + 1, size=n_orders)]
    )
    state_idx = rng.choice(len(STATES), size=n_orders, p=STATE_PROBS)
    state_arr = np.array([STATES[i] for i in state_idx])
    city_arr = np.array([CITIES[i] for i in state_idx])
    cust_df = pd.DataFrame(
        {
            "customer_id": cust_ids,
            "customer_unique_id": unique_ids,
            "customer_zip_code_prefix": rng.integers(10000, 99999, size=n_orders),
            "customer_city": city_arr,
            "customer_state": state_arr,
        }
    )

    # 4. Orders with delivery SLA timestamps
    order_ids = np.array([f"d{i:031x}" for i in range(1, n_orders + 1)])
    start_ts = pd.Timestamp("2022-01-01").value // 10**9
    end_ts = pd.Timestamp("2024-12-31").value // 10**9
    purchase_epochs = rng.integers(start_ts, end_ts, size=n_orders)
    purchase_ts = pd.to_datetime(purchase_epochs, unit="s")
    statuses = rng.choice(
        ["delivered", "shipped", "canceled", "processing"],
        size=n_orders,
        p=[0.95, 0.02, 0.02, 0.01],
    )

    base_days = np.array([STATE_BASE_DELIVERY_DAYS[s] for s in state_arr])
    estimated_days = np.round(base_days + rng.uniform(5.0, 14.0, size=n_orders), 1)
    actual_days = np.clip(
        base_days + rng.normal(loc=0.0, scale=4.5, size=n_orders),
        1.0,
        60.0,
    )
    # Inject ~8% late deliveries explicitly exceeding estimated_days
    late_mask = rng.random(n_orders) < 0.08
    actual_days = np.where(
        late_mask,
        estimated_days + rng.uniform(1.0, 12.0, size=n_orders),
        np.minimum(actual_days, estimated_days - 0.5),
    )

    delivered_epochs = purchase_epochs + (actual_days * 86400).astype(np.int64)
    estimated_epochs = purchase_epochs + (estimated_days * 86400).astype(np.int64)
    delivered_ts = pd.to_datetime(delivered_epochs, unit="s").strftime("%Y-%m-%d %H:%M:%S")
    estimated_ts = pd.to_datetime(estimated_epochs, unit="s").strftime("%Y-%m-%d %H:%M:%S")
    delivered_str = np.where(statuses == "delivered", delivered_ts, "")

    orders_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": cust_ids,
            "order_status": statuses,
            "order_purchase_timestamp": purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "order_delivered_customer_date": delivered_str,
            "order_estimated_delivery_date": estimated_ts,
        }
    )

    # 5. Order items: ~80% single-item, ~20% multi-item baskets (2-4 items)
    basket_sizes = rng.choice([1, 2, 3, 4], size=n_orders, p=[0.80, 0.13, 0.05, 0.02])
    total_items = int(basket_sizes.sum())
    item_order_ids = np.repeat(order_ids, basket_sizes)
    # Vectorized 1..k sequence per order
    order_item_seq = np.concatenate([np.arange(1, k + 1, dtype=np.int32) for k in basket_sizes])
    item_prices = np.round(rng.lognormal(mean=4.4, sigma=0.75, size=total_items).clip(9.9, 3500.0), 2)
    item_freight = np.round(rng.uniform(8.0, 45.0, size=total_items), 2)
    seller_pool = np.array([f"e{i:031x}" for i in range(1, 501)])

    items_df = pd.DataFrame(
        {
            "order_id": item_order_ids,
            "order_item_id": order_item_seq,
            "product_id": rng.choice(prod_ids, size=total_items),
            "seller_id": rng.choice(seller_pool, size=total_items),
            "price": item_prices,
            "freight_value": item_freight,
        }
    )

    # 6. Payments: ~92% single payment, ~8% split payments (e.g. credit_card + voucher)
    order_gross = (
        pd.DataFrame({"order_id": item_order_ids, "gross": item_prices + item_freight})
        .groupby("order_id", sort=False)["gross"]
        .sum()
        .reindex(order_ids)
        .to_numpy()
    )
    order_gross = np.round(order_gross, 2)

    is_split = rng.random(n_orders) < 0.08
    primary_types = rng.choice(PAYMENT_TYPES, size=n_orders, p=[0.74, 0.19, 0.05, 0.02])
    primary_installments = np.where(
        primary_types == "credit_card",
        rng.integers(1, 11, size=n_orders),
        1,
    )

    split_ratio = rng.uniform(0.55, 0.85, size=n_orders)
    primary_amounts = np.where(is_split, np.round(order_gross * split_ratio, 2), order_gross)
    secondary_amounts = np.round(order_gross - primary_amounts, 2)

    pay_primary = pd.DataFrame(
        {
            "order_id": order_ids,
            "payment_sequential": 1,
            "payment_type": primary_types,
            "payment_installments": primary_installments,
            "payment_value": primary_amounts,
        }
    )
    split_idx = np.where(is_split)[0]
    pay_secondary = pd.DataFrame(
        {
            "order_id": order_ids[split_idx],
            "payment_sequential": 2,
            "payment_type": "voucher",
            "payment_installments": 1,
            "payment_value": secondary_amounts[split_idx],
        }
    )
    payments_df = pd.concat([pay_primary, pay_secondary], ignore_index=True)

    # Optional dirty row injection for quarantine sink verification
    if dirty_rate > 0:
        n_dirty = max(1, int(n_orders * dirty_rate))
        bad_items = pd.DataFrame(
            {
                "order_id": order_ids[:n_dirty],
                "order_item_id": 99,
                "product_id": prod_ids[0],
                "seller_id": seller_pool[0],
                "price": -25.0,
                "freight_value": 10.0,
            }
        )
        bad_orders = pd.DataFrame(
            {
                "order_id": [f"bad_order_{i}" for i in range(n_dirty)],
                "customer_id": cust_ids[:n_dirty],
                "order_status": "delivered",
                "order_purchase_timestamp": "not-a-timestamp",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": "",
            }
        )
        items_df = pd.concat([items_df, bad_items], ignore_index=True)
        orders_df = pd.concat([orders_df, bad_orders], ignore_index=True)

    files = {
        "olist_customers_dataset.csv": cust_df,
        "olist_products_dataset.csv": prod_df,
        "olist_orders_dataset.csv": orders_df,
        "olist_order_items_dataset.csv": items_df,
        "olist_order_payments_dataset.csv": payments_df,
        "product_category_name_translation.csv": cat_df,
    }
    counts: dict[str, int] = {}
    for fname, frame in files.items():
        frame.to_csv(output_dir / fname, index=False)
        counts[fname] = len(frame)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download real Olist CSVs from HuggingFace or generate scaled synthetic data."
    )
    parser.add_argument(
        "--source",
        choices=("olist", "synthetic"),
        default="olist",
        help="Data source: 'olist' (real HuggingFace CSVs) or 'synthetic' (scaled generator).",
    )
    parser.add_argument(
        "--output-dir",
        default="data/raw",
        help="Destination directory for the 6 CSV files.",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=100_000,
        help="Number of orders to generate when --source synthetic.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic random seed when --source synthetic.",
    )
    parser.add_argument(
        "--dirty-rate",
        type=float,
        default=0.0,
        help="Optional fraction of dirty rows to inject when --source synthetic (e.g. 0.005).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force re-download of Olist CSVs even if already present.",
    )
    args = parser.parse_args(argv)

    out_dir = Path(args.output_dir)
    if args.source == "olist":
        counts = download_olist_csvs(out_dir, force=args.force)
        label = "Downloaded"
    else:
        counts = generate_olist_csvs(
            out_dir,
            n_orders=args.orders,
            seed=args.seed,
            dirty_rate=args.dirty_rate,
        )
        label = "Generated"

    for fname, count in counts.items():
        print(f"{label} {fname}: {count:,} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
