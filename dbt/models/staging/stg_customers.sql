with source_data as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by customer_id, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'customers') }}
)

select
    trim(customer_id)::text as customer_id,
    trim(customer_unique_id)::text as customer_unique_id,
    nullif(trim(customer_zip_code_prefix), '')::text as customer_zip_code_prefix,
    initcap(trim(customer_city))::text as customer_city,
    upper(trim(customer_state))::char(2) as customer_state,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
