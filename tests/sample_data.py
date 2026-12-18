"""Deterministic test fixtures matching the Olist 6-table relational contract."""

from __future__ import annotations

import pandas as pd


def source_id(number: int) -> str:
    return f"{number:032x}"


def raw_tables() -> dict[str, pd.DataFrame]:
    """Synthetic source rows: two items (2 categories) and two split payments on a delivered order,
    plus a repeat order by the same customer_unique_id and a canceled order."""
    return {
        "customers": pd.DataFrame(
            [
                [source_id(1), source_id(100), " sao paulo ", " sp "],
                [source_id(2), source_id(100), " sao paulo ", " sp "],
            ],
            columns=["customer_id", "customer_unique_id", "customer_city", "customer_state"],
        ),
        "products": pd.DataFrame(
            [
                [source_id(3), "livros"],
                [source_id(4), "beleza_saude"],
            ],
            columns=["product_id", "product_category_name"],
        ),
        "orders": pd.DataFrame(
            [
                [
                    source_id(10),
                    source_id(1),
                    "delivered",
                    "2018-01-02 12:00:00",
                    "2018-01-10 12:00:00",
                    "2018-01-12 12:00:00",
                ],
                [
                    source_id(11),
                    source_id(2),
                    "delivered",
                    "2018-01-15 12:00:00",
                    "2018-01-30 12:00:00",
                    "2018-01-25 12:00:00",
                ],
                [
                    source_id(12),
                    source_id(1),
                    "canceled",
                    "2018-01-03 12:00:00",
                    "",
                    "2018-01-15 12:00:00",
                ],
            ],
            columns=[
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ],
        ),
        "items": pd.DataFrame(
            [
                [source_id(10), "1", source_id(3), source_id(50), "10.50", "5.00"],
                [source_id(10), "2", source_id(4), source_id(51), "20.00", "7.50"],
                [source_id(11), "1", source_id(3), source_id(50), "15.00", "6.00"],
                [source_id(12), "1", source_id(3), source_id(50), "5.00", "2.00"],
            ],
            columns=["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
        ),
        "payments": pd.DataFrame(
            [
                [source_id(10), "1", " Credit_Card ", "3", "38.00"],
                [source_id(10), "2", "voucher", "1", "5.00"],
                [source_id(11), "1", "boleto", "1", "21.00"],
                [source_id(12), "1", "credit_card", "1", "7.00"],
            ],
            columns=[
                "order_id",
                "payment_sequential",
                "payment_type",
                "payment_installments",
                "payment_value",
            ],
        ),
        "categories": pd.DataFrame(
            [
                ["livros", "books"],
                ["beleza_saude", "health_beauty"],
            ],
            columns=["product_category_name", "product_category_name_english"],
        ),
    }
