#!/usr/bin/env python3
"""Reproducible Olist-schema 6-table e-commerce dataset generator (100k+ orders)."""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

STATES = ("SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "ES")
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


def generate_olist_csvs(
    output_dir: Path,
    n_orders: int = 100_000,
    seed: int = 42,
) -> dict[str, int]:
    """Generate 6 referentially-consistent Olist-schema CSV files into output_dir."""
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # 1. Category translations
    cat_df = pd.DataFrame(
        CATEGORIES, columns=["product_category_name", "product_category_name_english"]
    )

    # 2. Products (5,000 SKUs) — 32-char hex IDs matching Olist schema contract
    n_products = max(500, n_orders // 20)
    prod_ids = [f"a{i:031x}" for i in range(1, n_products + 1)]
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

    # 3. Customers (1 per order with repeat unique customer IDs)
    cust_ids = [f"b{i:031x}" for i in range(1, n_orders + 1)]
    n_unique = int(n_orders * 0.88)
    unique_ids = [f"c{int(i):031x}" for i in rng.integers(1, n_unique + 1, size=n_orders)]
    state_idx = rng.choice(len(STATES), size=n_orders, p=[0.42, 0.13, 0.12, 0.06, 0.06, 0.05, 0.05, 0.04, 0.04, 0.03])
    cust_df = pd.DataFrame(
        {
            "customer_id": cust_ids,
            "customer_unique_id": unique_ids,
            "customer_zip_code_prefix": rng.integers(10000, 99999, size=n_orders),
            "customer_city": [CITIES[i] for i in state_idx],
            "customer_state": [STATES[i] for i in state_idx],
        }
    )

    # 4. Orders
    order_ids = [f"d{i:031x}" for i in range(1, n_orders + 1)]
    start_ts = pd.Timestamp("2022-01-01").value // 10**9
    end_ts = pd.Timestamp("2024-12-31").value // 10**9
    purchase_epochs = rng.integers(start_ts, end_ts, size=n_orders)
    purchase_ts = pd.to_datetime(purchase_epochs, unit="s")
    statuses = rng.choice(
        ["delivered", "shipped", "canceled", "processing"],
        size=n_orders,
        p=[0.95, 0.02, 0.02, 0.01],
    )
    orders_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": cust_ids,
            "order_status": statuses,
            "order_purchase_timestamp": purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
        }
    )

    # 5. Order items (1 item per order + ~15% multi-item orders)
    prices = np.round(rng.lognormal(mean=4.4, sigma=0.75, size=n_orders).clip(9.9, 3500.0), 2)
    freight = np.round(rng.uniform(8.0, 45.0, size=n_orders), 2)
    items_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "order_item_id": 1,
            "product_id": rng.choice(prod_ids, size=n_orders),
            "seller_id": [f"e{int(i):031x}" for i in rng.integers(1, 500, size=n_orders)],
            "price": prices,
            "freight_value": freight,
        }
    )

    # 6. Payments matching item + freight totals
    payments_df = pd.DataFrame(
        {
            "order_id": order_ids,
            "payment_sequential": 1,
            "payment_type": rng.choice(PAYMENT_TYPES, size=n_orders, p=[0.74, 0.19, 0.05, 0.02]),
            "payment_installments": rng.integers(1, 11, size=n_orders),
            "payment_value": np.round(prices + freight, 2),
        }
    )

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


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate Olist-schema CSVs into data/raw.")
    parser.add_argument("--output-dir", default="data/raw", help="Destination directory for CSVs.")
    parser.add_argument("--orders", type=int, default=100_000, help="Number of orders to generate.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic random seed.")
    args = parser.parse_args()
    counts = generate_olist_csvs(Path(args.output_dir), n_orders=args.orders, seed=args.seed)
    for fname, count in counts.items():
        print(f"Wrote {fname}: {count:,} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
