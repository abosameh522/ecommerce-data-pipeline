-- depends_on: {{ ref('fct_orders') }}
-- depends_on: {{ ref('fct_order_items') }}

with expected_tables as (
    select
        'marts'::text as schema_name,
        'fct_orders'::text as table_name
    union all
    select
        'marts'::text as schema_name,
        'fct_order_items'::text as table_name
),

partition_status as (
    select
        e.schema_name,
        e.table_name,
        c.relkind::text as relkind,
        count(i.inhrelid)::integer as attached_partitions
    from expected_tables as e
    left join pg_catalog.pg_namespace as n
        on e.schema_name = n.nspname
    left join pg_catalog.pg_class as c
        on
            n.oid = c.relnamespace
            and e.table_name = c.relname
    left join pg_catalog.pg_inherits as i
        on c.oid = i.inhparent
    group by e.schema_name, e.table_name, c.relkind
)

select
    schema_name,
    table_name,
    relkind,
    attached_partitions
from partition_status
where
    relkind is distinct from 'p'
    or attached_partitions < 1
