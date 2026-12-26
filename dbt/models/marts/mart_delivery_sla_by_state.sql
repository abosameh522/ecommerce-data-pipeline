{{ config(materialized='view') }}

select
    c.customer_state,
    count(*)::integer as total_orders,
    count(*) filter (where f.is_delivered)::integer as delivered_orders,
    count(*) filter (where f.is_canceled)::integer as canceled_orders,
    count(*) filter (where f.is_late_delivery)::integer as late_delivered_orders,
    coalesce(sum(f.gross_order_value), 0.00)::numeric(18, 2) as gross_merchandise_value,
    round(avg(f.approval_hours)::numeric, 2)::numeric(18, 2) as avg_approval_hours,
    round(avg(f.delivery_days) filter (where f.is_delivered)::numeric, 2)::numeric(18, 2) as avg_delivery_days,
    round(
        avg(f.delay_vs_estimate_days) filter (where f.is_delivered)::numeric,
        2
    )::numeric(18, 2) as avg_delay_vs_estimate_days,
    round(
        (
            100.0 * count(*) filter (where f.is_late_delivery)
            / nullif(count(*) filter (where f.is_delivered), 0)
        )::numeric,
        2
    )::numeric(18, 2) as late_delivery_rate_pct
from {{ ref('fct_orders') }} as f
inner join {{ ref('dim_customers') }} as c
    on f.customer_sk = c.customer_sk
group by c.customer_state
order by c.customer_state
