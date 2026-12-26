-- depends_on: {{ ref('fct_orders') }}
-- depends_on: {{ ref('fct_order_items') }}
-- depends_on: {{ ref('fct_payments') }}
-- depends_on: {{ ref('mart_monthly_sales') }}
-- depends_on: {{ ref('mart_delivery_sla_by_state') }}
-- depends_on: {{ ref('mart_seller_performance') }}

with monetary_columns as (
    select
        table_schema,
        table_name,
        column_name,
        data_type,
        numeric_precision,
        numeric_scale
    from information_schema.columns
    where
        table_schema in ('raw', 'staging', 'intermediate', 'marts')
        and (
            data_type in ('real', 'double precision')
            or (
                table_schema = 'marts'
                and (
                    column_name like '%price%'
                    or column_name like '%freight%'
                    or column_name like '%payment_value%'
                    or column_name like '%revenue%'
                    or column_name like '%subtotal%'
                    or column_name like '%gross_%value%'
                    or column_name = 'payment_variance'
                )
                and not (
                    data_type = 'numeric'
                    and numeric_precision = 18
                    and numeric_scale = 2
                )
            )
        )
)

select
    table_schema,
    table_name,
    column_name,
    data_type,
    numeric_precision,
    numeric_scale
from monetary_columns
