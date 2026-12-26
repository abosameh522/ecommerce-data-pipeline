{{
    config(
        materialized='partitioned_incremental',
        unique_key=['order_id', 'order_purchase_date'],
        partition_by='order_purchase_date',
        partition_indexes=[
            {
                'name': 'idx_fct_orders_purchase_date_brin',
                'type': 'brin',
                'columns': ['order_purchase_date'],
                'with_options': 'pages_per_range = 32'
            },
            {
                'name': 'idx_fct_orders_customer_date',
                'type': 'btree',
                'columns': ['customer_sk', 'order_purchase_date']
            },
            {
                'name': 'idx_fct_orders_status_date',
                'type': 'btree',
                'columns': ['order_status', 'order_purchase_date']
            }
        ]
    )
}}

select
    o.order_id,
    o.order_purchase_date,
    c.customer_sk,
    o.customer_id,
    to_char(o.order_purchase_date, 'YYYYMMDD')::integer as purchase_date_key,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    o.approval_hours::numeric(18, 2) as approval_hours,
    o.delivery_days::numeric(18, 2) as delivery_days,
    o.delay_vs_estimate_days::numeric(18, 2) as delay_vs_estimate_days,
    o.is_delivered,
    o.is_canceled,
    o.is_late_delivery,
    o.item_count,
    o.item_subtotal::numeric(18, 2) as item_subtotal,
    o.freight_total::numeric(18, 2) as freight_total,
    o.gross_order_value::numeric(18, 2) as gross_order_value,
    o.total_payment_value::numeric(18, 2) as total_payment_value,
    o.payment_variance::numeric(18, 2) as payment_variance,
    o.first_batch_date,
    o.last_batch_date,
    o.load_batch_id
from {{ ref('int_orders_enriched') }} as o
left join {{ ref('dim_customers') }} as c
    on
        o.customer_id = c.customer_id
        and (o.first_batch_date::timestamp at time zone 'UTC') >= c.valid_from
        and (
            (o.first_batch_date::timestamp at time zone 'UTC') < c.valid_to
            or c.valid_to is null
        )
{% if is_incremental() %}
    where o.last_batch_date >= (
        '{{ var("batch_date") }}'::date - interval '{{ var("incremental_lookback_days", 3) }} days'
    )::date
{% endif %}
