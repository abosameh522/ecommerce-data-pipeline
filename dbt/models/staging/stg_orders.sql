with source_data as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by order_id, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'orders') }}
)

select
    trim(order_id)::text as order_id,
    trim(customer_id)::text as customer_id,
    lower(trim(order_status))::text as order_status,
    order_purchase_timestamp::timestamp as order_purchase_timestamp,
    order_purchase_timestamp::date as order_purchase_date,
    order_approved_at::timestamp as order_approved_at,
    order_delivered_carrier_date::timestamp as order_delivered_carrier_date,
    order_delivered_customer_date::timestamp as order_delivered_customer_date,
    order_estimated_delivery_date::timestamp as order_estimated_delivery_date,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
