with order_history as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_purchase_date,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        batch_date,
        load_batch_id,
        min(batch_date) over (partition by order_id) as first_batch_date,
        max(batch_date) over (partition by order_id) as order_last_batch_date,
        row_number() over (
            partition by order_id
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_orders') }}
),

latest_orders as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_purchase_date,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        first_batch_date,
        order_last_batch_date,
        load_batch_id
    from order_history
    where row_num = 1
),

latest_items_ranked as (
    select
        order_id,
        order_item_id,
        price,
        freight_value,
        gross_item_value,
        batch_date,
        row_number() over (
            partition by order_id, order_item_id
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_order_items') }}
),

item_totals as (
    select
        order_id,
        count(*)::integer as item_count,
        coalesce(sum(price), 0.00)::numeric(18, 2) as item_subtotal,
        coalesce(sum(freight_value), 0.00)::numeric(18, 2) as freight_total,
        coalesce(sum(gross_item_value), 0.00)::numeric(18, 2) as gross_order_value,
        max(batch_date) as max_item_batch_date
    from latest_items_ranked
    where row_num = 1
    group by order_id
),

latest_payments_ranked as (
    select
        order_id,
        payment_sequential,
        payment_value,
        batch_date,
        row_number() over (
            partition by order_id, payment_sequential
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_order_payments') }}
),

payment_totals as (
    select
        order_id,
        coalesce(sum(payment_value), 0.00)::numeric(18, 2) as total_payment_value,
        max(batch_date) as max_payment_batch_date
    from latest_payments_ranked
    where row_num = 1
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_purchase_date,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    case
        when o.order_approved_at is not null
            then round(
                (extract(epoch from (o.order_approved_at - o.order_purchase_timestamp)) / 3600.0)::numeric,
                2
            )::numeric(18, 2)
    end as approval_hours,
    case
        when o.order_delivered_customer_date is not null
            then round(
                (extract(epoch from (o.order_delivered_customer_date - o.order_purchase_timestamp)) / 86400.0)::numeric,
                2
            )::numeric(18, 2)
    end as delivery_days,
    case
        when
            o.order_delivered_customer_date is not null
            and o.order_estimated_delivery_date is not null
            then round(
                (
                    extract(
                        epoch from (o.order_delivered_customer_date - o.order_estimated_delivery_date)
                    ) / 86400.0
                )::numeric,
                2
            )::numeric(18, 2)
    end as delay_vs_estimate_days,
    (o.order_status = 'delivered') as is_delivered,
    (o.order_status = 'canceled') as is_canceled,
    case
        when
            o.order_status = 'delivered'
            and o.order_delivered_customer_date is not null
            and o.order_estimated_delivery_date is not null
            then (o.order_delivered_customer_date > o.order_estimated_delivery_date)
        else false
    end as is_late_delivery,
    coalesce(i.item_count, 0)::integer as item_count,
    coalesce(i.item_subtotal, 0.00)::numeric(18, 2) as item_subtotal,
    coalesce(i.freight_total, 0.00)::numeric(18, 2) as freight_total,
    coalesce(i.gross_order_value, 0.00)::numeric(18, 2) as gross_order_value,
    coalesce(p.total_payment_value, 0.00)::numeric(18, 2) as total_payment_value,
    (
        coalesce(p.total_payment_value, 0.00) - coalesce(i.gross_order_value, 0.00)
    )::numeric(18, 2) as payment_variance,
    o.first_batch_date,
    greatest(
        o.order_last_batch_date,
        coalesce(i.max_item_batch_date, o.order_last_batch_date),
        coalesce(p.max_payment_batch_date, o.order_last_batch_date)
    ) as last_batch_date,
    o.load_batch_id
from latest_orders as o
left join item_totals as i
    on o.order_id = i.order_id
left join payment_totals as p
    on o.order_id = p.order_id
