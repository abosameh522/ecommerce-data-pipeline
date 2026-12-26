with ordered as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_date,
        load_batch_id,
        row_number() over (
            partition by customer_id
            order by batch_date asc
        ) as asc_rn,
        lag(customer_unique_id) over (
            partition by customer_id
            order by batch_date asc
        ) as prev_unique_id,
        lag(customer_zip_code_prefix) over (
            partition by customer_id
            order by batch_date asc
        ) as prev_zip_code_prefix,
        lag(customer_city) over (
            partition by customer_id
            order by batch_date asc
        ) as prev_city,
        lag(customer_state) over (
            partition by customer_id
            order by batch_date asc
        ) as prev_state
    from {{ ref('stg_customers') }}
),

change_markers as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_date,
        load_batch_id,
        case
            when asc_rn = 1 then 1
            when (
                customer_unique_id,
                customer_zip_code_prefix,
                customer_city,
                customer_state
            ) is distinct from (
                prev_unique_id,
                prev_zip_code_prefix,
                prev_city,
                prev_state
            )
                then 1
            else 0
        end as is_change_row
    from ordered
),

version_groups as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_date,
        load_batch_id,
        sum(is_change_row) over (
            partition by customer_id
            order by batch_date asc
            rows between unbounded preceding and current row
        ) as version_num
    from change_markers
),

version_bounds as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_date,
        load_batch_id,
        min(batch_date) over (
            partition by customer_id, version_num
        ) as effective_batch_date,
        row_number() over (
            partition by customer_id
            order by batch_date desc
        ) as latest_rn
    from version_groups
)

select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    effective_batch_date,
    (effective_batch_date::timestamp at time zone 'UTC') as attribute_effective_at,
    batch_date as last_batch_date,
    load_batch_id
from version_bounds
where latest_rn = 1
