with source_data as (
    select
        product_id,
        product_category_name,
        product_name_length,
        product_description_length,
        product_photos_qty,
        product_weight_g,
        product_length_cm,
        product_height_cm,
        product_width_cm,
        batch_date,
        load_batch_id,
        ingested_at,
        row_number() over (
            partition by product_id, batch_date
            order by ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ source('raw', 'products') }}
)

select
    trim(product_id)::text as product_id,
    nullif(trim(product_category_name), '')::text as product_category_name,
    product_name_length::integer as product_name_length,
    product_description_length::integer as product_description_length,
    product_photos_qty::integer as product_photos_qty,
    product_weight_g::integer as product_weight_g,
    product_length_cm::integer as product_length_cm,
    product_height_cm::integer as product_height_cm,
    product_width_cm::integer as product_width_cm,
    batch_date::date as batch_date,
    load_batch_id::text as load_batch_id,
    ingested_at::timestamptz as ingested_at
from source_data
where row_num = 1
