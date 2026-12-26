with latest_products as (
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
        batch_date as last_batch_date,
        row_number() over (
            partition by product_id
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_products') }}
),

latest_categories as (
    select
        product_category_name,
        product_category_name_english,
        row_number() over (
            partition by product_category_name
            order by batch_date desc, ingested_at desc, load_batch_id desc
        ) as row_num
    from {{ ref('stg_category_translations') }}
)

select
    {{ surrogate_key(['p.product_id']) }} as product_sk,
    p.product_id,
    coalesce(p.product_category_name, 'unknown')::text as category_pt,
    coalesce(c.product_category_name_english, 'unknown')::text as category_en,
    p.product_name_length,
    p.product_description_length,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    p.product_photos_qty,
    p.last_batch_date
from latest_products as p
left join latest_categories as c
    on
        p.product_category_name = c.product_category_name
        and c.row_num = 1
where p.row_num = 1
