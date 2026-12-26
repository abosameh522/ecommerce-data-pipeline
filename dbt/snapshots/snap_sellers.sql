{% snapshot snap_sellers %}

{{
    config(
        target_schema='snapshots',
        unique_key='seller_id',
        strategy='timestamp',
        updated_at='attribute_effective_at'
    )
}}

    select
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        effective_batch_date,
        attribute_effective_at,
        last_batch_date,
        load_batch_id
    from {{ ref('int_sellers_current') }}

{% endsnapshot %}
