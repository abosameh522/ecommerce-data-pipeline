{{ config(materialized='view') }}

select
    s.seller_sk,
    s.seller_id,
    s.seller_city,
    s.seller_state,
    s.valid_from,
    s.valid_to,
    s.is_current,
    count(distinct i.order_id)::integer as order_count,
    count(*)::integer as items_sold,
    coalesce(sum(i.unit_price), 0.00)::numeric(18, 2) as item_revenue,
    coalesce(sum(i.freight_value), 0.00)::numeric(18, 2) as freight_revenue,
    coalesce(sum(i.gross_item_value), 0.00)::numeric(18, 2) as gross_merchandise_value,
    round(
        (100.0 * sum(i.freight_value) / nullif(sum(i.unit_price), 0))::numeric,
        2
    )::numeric(18, 2) as freight_to_price_ratio_pct,
    count(*) filter (where i.order_status = 'delivered')::integer as delivered_items,
    count(*) filter (where i.is_late_delivery)::integer as late_delivered_items,
    round(
        (
            100.0 * count(*) filter (where i.is_late_delivery)
            / nullif(count(*) filter (where i.order_status = 'delivered'), 0)
        )::numeric,
        2
    )::numeric(18, 2) as late_delivery_rate_pct
from {{ ref('fct_order_items') }} as i
inner join {{ ref('dim_sellers') }} as s
    on i.seller_sk = s.seller_sk
group by
    s.seller_sk,
    s.seller_id,
    s.seller_city,
    s.seller_state,
    s.valid_from,
    s.valid_to,
    s.is_current
order by gross_merchandise_value desc, s.seller_id asc
