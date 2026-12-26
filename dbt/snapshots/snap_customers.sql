{% snapshot snap_customers %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='attribute_effective_at'
    )
}}

    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        effective_batch_date,
        attribute_effective_at,
        last_batch_date,
        load_batch_id
    from {{ ref('int_customers_current') }}

{% endsnapshot %}
