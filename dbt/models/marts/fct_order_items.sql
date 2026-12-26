{{
    config(
        materialized='partitioned_incremental',
        unique_key=['order_id', 'order_item_id', 'order_purchase_date'],
        partition_by='order_purchase_date',
        partition_indexes=[
            {
                'name': 'idx_fct_order_items_purchase_date_brin',
                'type': 'brin',
                'columns': ['order_purchase_date'],
                'with_options': 'pages_per_range = 32'
            },
            {
                'name': 'idx_fct_order_items_seller_date',
                'type': 'btree',
                'columns': ['seller_sk', 'order_purchase_date']
            },
            {
                'name': 'idx_fct_order_items_product_date',
                'type': 'btree',
                'columns': ['product_sk', 'order_purchase_date']
            }
        ]
    )
}}

with item_history as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        gross_item_value,
        batch_date,
        load_batch_id,
        min(batch_date) over (partition by order_id, order_item_id) as first_batch_date,
        max(batch_date) over (partition by order_id, order_item_id) as last_batch_date,
        row_number() over (
            partition by order_id, order_item_id
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_order_items') }}
),

latest_items as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        gross_item_value,
        first_batch_date,
        last_batch_date,
        load_batch_id
    from item_history
    where row_num = 1
)

select
    i.order_id,
    i.order_item_id,
    o.order_purchase_date,
    c.customer_sk,
    s.seller_sk,
    p.product_sk,
    to_char(o.order_purchase_date, 'YYYYMMDD')::integer as purchase_date_key,
    1::integer as quantity,
    i.price::numeric(18, 2) as unit_price,
    i.freight_value::numeric(18, 2) as freight_value,
    i.gross_item_value::numeric(18, 2) as gross_item_value,
    i.shipping_limit_date,
    o.order_status,
    o.is_late_delivery,
    i.first_batch_date,
    greatest(i.last_batch_date, o.last_batch_date) as last_batch_date,
    o.load_batch_id
from latest_items as i
inner join {{ ref('int_orders_enriched') }} as o
    on i.order_id = o.order_id
left join {{ ref('dim_customers') }} as c
    on
        o.customer_id = c.customer_id
        and (o.first_batch_date::timestamp at time zone 'UTC') >= c.valid_from
        and (
            (o.first_batch_date::timestamp at time zone 'UTC') < c.valid_to
            or c.valid_to is null
        )
left join {{ ref('dim_sellers') }} as s
    on
        i.seller_id = s.seller_id
        and (i.first_batch_date::timestamp at time zone 'UTC') >= s.valid_from
        and (
            (i.first_batch_date::timestamp at time zone 'UTC') < s.valid_to
            or s.valid_to is null
        )
left join {{ ref('dim_products') }} as p
    on i.product_id = p.product_id
{% if is_incremental() %}
    where greatest(i.last_batch_date, o.last_batch_date) >= (
        '{{ var("batch_date") }}'::date - interval '{{ var("incremental_lookback_days", 3) }} days'
    )::date
{% endif %}
