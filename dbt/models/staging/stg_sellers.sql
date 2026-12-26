with source_data as (
    select
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by seller_id, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'sellers') }}
)

select
    trim(seller_id)::text as seller_id,
    nullif(trim(seller_zip_code_prefix), '')::text as seller_zip_code_prefix,
    initcap(trim(seller_city))::text as seller_city,
    upper(trim(seller_state))::char(2) as seller_state,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
