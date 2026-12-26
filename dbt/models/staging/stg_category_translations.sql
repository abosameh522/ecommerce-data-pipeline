with source_data as (
    select
        product_category_name,
        product_category_name_english,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by product_category_name, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'category_translations') }}
)

select
    trim(product_category_name)::text as product_category_name,
    trim(product_category_name_english)::text as product_category_name_english,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
