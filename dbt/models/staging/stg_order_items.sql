with source_data as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by order_id, order_item_id, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'order_items') }}
)

select
    trim(order_id)::text as order_id,
    order_item_id::integer as order_item_id,
    trim(product_id)::text as product_id,
    trim(seller_id)::text as seller_id,
    shipping_limit_date::timestamp as shipping_limit_date,
    price::numeric(18, 2) as price,
    freight_value::numeric(18, 2) as freight_value,
    (price::numeric(18, 2) + freight_value::numeric(18, 2))::numeric(18, 2) as gross_item_value,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
