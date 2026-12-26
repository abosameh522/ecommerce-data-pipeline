select
    order_id,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date
from {{ ref('fct_orders') }}
where
    (order_approved_at is not null and order_purchase_timestamp > order_approved_at)
    or (order_delivered_carrier_date is not null and order_purchase_timestamp > order_delivered_carrier_date)
    or (
        order_delivered_customer_date is not null
        and order_delivered_carrier_date is not null
        and order_delivered_carrier_date > order_delivered_customer_date
    )
    or (order_delivered_customer_date is not null and order_purchase_timestamp > order_delivered_customer_date)
