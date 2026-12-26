with customer_windows as (
    select
        'snap_customers'::text as snapshot_name,
        customer_id as entity_id,
        dbt_valid_from as valid_from,
        dbt_valid_to as valid_to,
        lead(dbt_valid_from) over (
            partition by customer_id
            order by dbt_valid_from asc, dbt_scd_id asc
        ) as next_valid_from,
        count(*) filter (where dbt_valid_to is null) over (
            partition by customer_id
        ) as current_row_count
    from {{ ref('snap_customers') }}
),

seller_windows as (
    select
        'snap_sellers'::text as snapshot_name,
        seller_id as entity_id,
        dbt_valid_from as valid_from,
        dbt_valid_to as valid_to,
        lead(dbt_valid_from) over (
            partition by seller_id
            order by dbt_valid_from asc, dbt_scd_id asc
        ) as next_valid_from,
        count(*) filter (where dbt_valid_to is null) over (
            partition by seller_id
        ) as current_row_count
    from {{ ref('snap_sellers') }}
),

all_windows as (
    select
        snapshot_name,
        entity_id,
        valid_from,
        valid_to,
        next_valid_from,
        current_row_count
    from customer_windows
    union all
    select
        snapshot_name,
        entity_id,
        valid_from,
        valid_to,
        next_valid_from,
        current_row_count
    from seller_windows
)

select
    snapshot_name,
    entity_id,
    valid_from,
    valid_to,
    next_valid_from,
    current_row_count
from all_windows
where
    current_row_count <> 1
    or (valid_to is not null and valid_to <= valid_from)
    or (next_valid_from is not null and (valid_to is null or valid_to > next_valid_from))
