{{ config(materialized='view') }}

with monthly_agg as (
    select
        date_trunc('month', f.order_purchase_date)::date as order_month,
        count(*)::integer as total_orders,
        count(*) filter (where f.is_delivered)::integer as delivered_orders,
        count(*) filter (where f.is_canceled)::integer as canceled_orders,
        count(*) filter (where f.is_late_delivery)::integer as late_delivered_orders,
        coalesce(sum(f.item_subtotal), 0.00)::numeric(18, 2) as item_revenue,
        coalesce(sum(f.freight_total), 0.00)::numeric(18, 2) as freight_revenue,
        coalesce(sum(f.gross_order_value), 0.00)::numeric(18, 2) as gross_merchandise_value,
        coalesce(sum(f.total_payment_value), 0.00)::numeric(18, 2) as total_payment_value,
        round(avg(f.delivery_days) filter (where f.is_delivered)::numeric, 2)::numeric(18, 2) as avg_delivery_days,
        round(
            (
                100.0 * count(*) filter (where f.is_late_delivery)
                / nullif(count(*) filter (where f.is_delivered), 0)
            )::numeric,
            2
        )::numeric(18, 2) as late_delivery_rate_pct
    from {{ ref('fct_orders') }} as f
    group by date_trunc('month', f.order_purchase_date)::date
)

select
    m.order_month,
    m.total_orders,
    m.delivered_orders,
    m.canceled_orders,
    m.late_delivered_orders,
    m.item_revenue,
    m.freight_revenue,
    m.gross_merchandise_value,
    m.total_payment_value,
    round(
        (
            100.0 * (
                m.gross_merchandise_value
                - lag(m.gross_merchandise_value) over (order by m.order_month)
            )
            / nullif(lag(m.gross_merchandise_value) over (order by m.order_month), 0)
        )::numeric,
        2
    )::numeric(18, 2) as mom_gmv_growth_pct,
    m.avg_delivery_days,
    m.late_delivery_rate_pct
from monthly_agg as m
order by m.order_month
