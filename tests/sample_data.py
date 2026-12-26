"""Deterministic test fixtures matching the 7-table Olist relational contract."""

from __future__ import annotations

import pandas as pd


def source_id(number: int) -> str:
    return f"{number:032x}"


def raw_tables() -> dict[str, pd.DataFrame]:
    """Synthetic source rows covering all 7 Olist tables and multiple order statuses."""
    return {
        "customers": pd.DataFrame(
            [
                [source_id(1), source_id(100), "01310", " sao paulo ", " sp "],
                [source_id(2), source_id(100), "01311", " sao paulo ", " sp "],
            ],
            columns=[
                "customer_id",
                "customer_unique_id",
                "customer_zip_code_prefix",
                "customer_city",
                "customer_state",
            ],
        ),
        "sellers": pd.DataFrame(
            [
                [source_id(50), "20040", " rio de janeiro ", " rj "],
                [source_id(51), "30130", " belo horizonte ", " mg "],
            ],
            columns=["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        ),
        "categories": pd.DataFrame(
            [
                ["livros", "books"],
                ["beleza_saude", "health_beauty"],
            ],
            columns=["product_category_name", "product_category_name_english"],
        ),
        "products": pd.DataFrame(
            [
                [source_id(3), "livros", "25", "180", "2", "450", "22", "4", "15"],
                [source_id(4), "beleza_saude", "40", "320", "3", "600", "18", "10", "12"],
            ],
            columns=[
                "product_id",
                "product_category_name",
                "product_name_lenght",
                "product_description_lenght",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm",
            ],
        ),
        "orders": pd.DataFrame(
            [
                [
                    source_id(10),
                    source_id(1),
                    "delivered",
                    "2024-06-01 10:00:00",
                    "2024-06-01 11:00:00",
                    "2024-06-02 09:00:00",
                    "2024-06-05 14:00:00",
                    "2024-06-10 12:00:00",
                ],
                [
                    source_id(11),
                    source_id(2),
                    "shipped",
                    "2024-06-01 12:00:00",
                    "2024-06-01 13:00:00",
                    "2024-06-02 15:00:00",
                    "",
                    "2024-06-12 12:00:00",
                ],
                [
                    source_id(12),
                    source_id(1),
                    "canceled",
                    "2024-06-01 08:00:00",
                    "",
                    "",
                    "",
                    "2024-06-15 12:00:00",
                ],
            ],
            columns=[
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ],
        ),
        "order_items": pd.DataFrame(
            [
                [
                    source_id(10),
                    "1",
                    source_id(3),
                    source_id(50),
                    "2024-06-04 10:00:00",
                    "10.50",
                    "5.00",
                ],
                [
                    source_id(10),
                    "2",
                    source_id(4),
                    source_id(51),
                    "2024-06-04 10:00:00",
                    "20.00",
                    "7.50",
                ],
                [
                    source_id(11),
                    "1",
                    source_id(3),
                    source_id(50),
                    "2024-06-05 12:00:00",
                    "15.00",
                    "6.00",
                ],
                [
                    source_id(12),
                    "1",
                    source_id(3),
                    source_id(50),
                    "2024-06-05 08:00:00",
                    "5.00",
                    "2.00",
                ],
            ],
            columns=[
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id",
                "shipping_limit_date",
                "price",
                "freight_value",
            ],
        ),
        "order_payments": pd.DataFrame(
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
    }
