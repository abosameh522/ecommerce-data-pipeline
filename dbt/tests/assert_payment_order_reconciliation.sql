with order_payments_agg as (
    select
        order_id,
        coalesce(sum(payment_value), 0.00)::numeric(18, 2) as payments_sum
    from {{ ref('fct_payments') }}
    group by order_id
),

variance_check as (
    select
        o.order_id,
        o.gross_order_value,
        o.total_payment_value,
        o.payment_variance,
        coalesce(p.payments_sum, 0.00)::numeric(18, 2) as payments_sum
    from {{ ref('fct_orders') }} as o
    left join order_payments_agg as p
        on o.order_id = p.order_id
    where
        o.total_payment_value <> coalesce(p.payments_sum, 0.00)::numeric(18, 2)
        or (
            o.item_count > 0
            and p.order_id is not null
            and abs(o.payment_variance) > {{ var('payment_reconciliation_tolerance', 0.00) }}::numeric(18, 2)
        )
)

select
    order_id,
    gross_order_value,
    total_payment_value,
    payment_variance,
    payments_sum
from variance_check
