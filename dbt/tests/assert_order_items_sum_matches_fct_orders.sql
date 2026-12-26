with item_agg as (
    select
        order_id,
        count(*)::integer as agg_item_count,
        coalesce(sum(unit_price), 0.00)::numeric(18, 2) as agg_item_subtotal,
        coalesce(sum(freight_value), 0.00)::numeric(18, 2) as agg_freight_total,
        coalesce(sum(gross_item_value), 0.00)::numeric(18, 2) as agg_gross_value
    from {{ ref('fct_order_items') }}
    group by order_id
)

select
    o.order_id,
    o.item_count,
    coalesce(i.agg_item_count, 0)::integer as agg_item_count,
    o.gross_order_value,
    coalesce(i.agg_gross_value, 0.00)::numeric(18, 2) as agg_gross_value
from {{ ref('fct_orders') }} as o
full outer join item_agg as i
    on o.order_id = i.order_id
where
    o.order_id is null
    or o.item_count <> coalesce(i.agg_item_count, 0)
    or o.item_subtotal <> coalesce(i.agg_item_subtotal, 0.00)::numeric(18, 2)
    or o.freight_total <> coalesce(i.agg_freight_total, 0.00)::numeric(18, 2)
    or o.gross_order_value <> coalesce(i.agg_gross_value, 0.00)::numeric(18, 2)
