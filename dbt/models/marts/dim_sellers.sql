select
    {{ surrogate_key(['seller_id', 'dbt_valid_from']) }} as seller_sk,
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current
from {{ ref('snap_sellers') }}
