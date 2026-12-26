{{
    config(
        materialized='incremental',
        unique_key='payment_sk',
        incremental_strategy='delete+insert',
        post_hook=[
            "create index if not exists idx_fct_payments_date_type on " ~ this ~ " (purchase_date_key, payment_type)",
            "create index if not exists idx_fct_payments_order_id on " ~ this ~ " (order_id)"
        ]
    )
}}

with payment_history as (
    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        batch_date,
        load_batch_id,
        min(batch_date) over (partition by order_id, payment_sequential) as first_batch_date,
        max(batch_date) over (partition by order_id, payment_sequential) as last_batch_date,
        row_number() over (
            partition by order_id, payment_sequential
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_order_payments') }}
),

latest_payments as (
    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        first_batch_date,
        last_batch_date,
        load_batch_id
    from payment_history
    where row_num = 1
)

select
    {{ surrogate_key(['pay.order_id', 'pay.payment_sequential']) }} as payment_sk,
    pay.order_id,
    pay.payment_sequential,
    c.customer_sk,
    to_char(o.order_purchase_date, 'YYYYMMDD')::integer as purchase_date_key,
    o.order_purchase_date,
    pay.payment_type,
    pay.payment_installments,
    pay.payment_value::numeric(18, 2) as payment_value,
    o.order_status,
    pay.first_batch_date,
    greatest(pay.last_batch_date, o.last_batch_date) as last_batch_date,
    o.load_batch_id
from latest_payments as pay
inner join {{ ref('int_orders_enriched') }} as o
    on pay.order_id = o.order_id
left join {{ ref('dim_customers') }} as c
    on
        o.customer_id = c.customer_id
        and (o.first_batch_date::timestamp at time zone 'UTC') >= c.valid_from
        and (
            (o.first_batch_date::timestamp at time zone 'UTC') < c.valid_to
            or c.valid_to is null
        )
{% if is_incremental() %}
    where greatest(pay.last_batch_date, o.last_batch_date) >= (
        '{{ var("batch_date") }}'::date - interval '{{ var("incremental_lookback_days", 3) }} days'
    )::date
{% endif %}
