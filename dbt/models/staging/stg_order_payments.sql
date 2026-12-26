with source_data as (
    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by order_id, payment_sequential, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'order_payments') }}
)

select
    trim(order_id)::text as order_id,
    payment_sequential::integer as payment_sequential,
    lower(trim(payment_type))::text as payment_type,
    payment_installments::integer as payment_installments,
    payment_value::numeric(18, 2) as payment_value,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
