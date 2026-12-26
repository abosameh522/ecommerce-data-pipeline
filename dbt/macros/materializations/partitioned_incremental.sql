{% materialization partitioned_incremental, adapter='postgres' %}
    {%- set partition_column = config.require('partition_by') -%}
    {%- set raw_unique_key = config.require('unique_key') -%}
    {%- if raw_unique_key is string -%}
        {%- set unique_key = [raw_unique_key] -%}
    {%- else -%}
        {%- set unique_key = raw_unique_key -%}
    {%- endif -%}

    {%- if partition_column not in unique_key -%}
        {{ exceptions.raise_compiler_error(
            "partitioned_incremental requires partition_by column '"
            ~ partition_column ~ "' to be included in unique_key " ~ unique_key
        ) }}
    {%- endif -%}

    {%- set partition_indexes = config.get('partition_indexes', default=[]) -%}
    {%- set target_relation = this.incorporate(type='table') -%}
    {%- set existing_relation = load_cached_relation(this) -%}
    {%- set tmp_relation = make_temp_relation(target_relation) -%}

    {%- set is_partitioned = false -%}
    {%- if existing_relation is not none and existing_relation.type == 'table' -%}
        {%- set relkind_query -%}
            select c.relkind::text
            from pg_catalog.pg_class as c
            inner join pg_catalog.pg_namespace as n
                on c.relnamespace = n.oid
            where n.nspname = '{{ existing_relation.schema }}'
              and c.relname = '{{ existing_relation.identifier }}'
        {%- endset -%}
        {%- set relkind_res = run_query(relkind_query) -%}
        {%- if relkind_res.rows | length > 0 and relkind_res.rows[0][0] == 'p' -%}
            {%- set is_partitioned = true -%}
        {%- endif -%}
    {%- endif -%}

    {{ run_hooks(pre_hooks, inside_transaction=False) }}
    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {%- call statement('drop_tmp_before') -%}
        drop table if exists {{ tmp_relation.render() }}
    {%- endcall -%}

    {%- call statement('create_tmp') -%}
        {{ create_table_as(true, tmp_relation, sql) }}
    {%- endcall -%}

    {%- set col_query -%}
        select
            a.attname::text as col_name,
            pg_catalog.format_type(a.atttypid, a.atttypmod)::text as col_type
        from pg_catalog.pg_attribute as a
        where a.attrelid = '{{ tmp_relation.render() }}'::pg_catalog.regclass
          and a.attnum > 0
          and not a.attisdropped
        order by a.attnum
    {%- endset -%}
    {%- set col_res = run_query(col_query) -%}
    {%- set col_names = [] -%}
    {%- set col_defs = [] -%}
    {%- for row in col_res.rows -%}
        {%- set col_name = row[0] -%}
        {%- set col_type = row[1] -%}
        {%- do col_names.append(adapter.quote(col_name)) -%}
        {%- if col_name in unique_key -%}
            {%- do col_defs.append(adapter.quote(col_name) ~ ' ' ~ col_type ~ ' not null') -%}
        {%- else -%}
            {%- do col_defs.append(adapter.quote(col_name) ~ ' ' ~ col_type) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- set cols_csv = col_names | join(', ') -%}

    {%- if existing_relation is none or should_full_refresh() or not is_partitioned -%}
        {%- call statement('drop_existing') -%}
            drop {% if existing_relation is not none and existing_relation.is_view %}view{% else %}table{% endif %} if exists {{ target_relation.render() }} cascade
        {%- endcall -%}

        {%- set pk_cols = [] -%}
        {%- for key in unique_key -%}
            {%- do pk_cols.append(adapter.quote(key)) -%}
        {%- endfor -%}

        {%- call statement('create_partitioned_parent') -%}
            create table {{ target_relation.render() }} (
                {{ col_defs | join(',\n                ') }},
                primary key ({{ pk_cols | join(', ') }})
            ) partition by range ({{ adapter.quote(partition_column) }})
        {%- endcall -%}

        {%- for idx in partition_indexes -%}
            {%- set idx_name = idx['name'] -%}
            {%- set idx_method = idx.get('type', 'btree') -%}
            {%- set idx_cols = [] -%}
            {%- for col in idx['columns'] -%}
                {%- do idx_cols.append(adapter.quote(col)) -%}
            {%- endfor -%}
            {%- set idx_with = idx.get('with_options', none) -%}
            {%- call statement('create_index_' ~ loop.index) -%}
                create index if not exists {{ adapter.quote(idx_name) }}
                on {{ target_relation.render() }}
                using {{ idx_method }} ({{ idx_cols | join(', ') }})
                {%- if idx_with is not none %} with ({{ idx_with }}){% endif %}
            {%- endcall -%}
        {%- endfor -%}

        {{ ensure_monthly_partitions(target_relation, 'select ' ~ adapter.quote(partition_column) ~ ' from ' ~ tmp_relation.render(), adapter.quote(partition_column)) }}

        {%- call statement('main') -%}
            insert into {{ target_relation.render() }} ({{ cols_csv }})
            select {{ cols_csv }}
            from {{ tmp_relation.render() }}
        {%- endcall -%}
    {%- else -%}
        {%- set row_count_res = run_query('select count(*) from ' ~ tmp_relation.render()) -%}
        {%- set staged_count = row_count_res.rows[0][0] | int -%}

        {%- if staged_count > 0 -%}
            {{ ensure_monthly_partitions(target_relation, 'select ' ~ adapter.quote(partition_column) ~ ' from ' ~ tmp_relation.render(), adapter.quote(partition_column)) }}

            {%- call statement('main') -%}
                delete from {{ target_relation.render() }} as _target
                using {{ tmp_relation.render() }} as _src
                where
                {%- for key in unique_key %}
                    _target.{{ adapter.quote(key) }} = _src.{{ adapter.quote(key) }}
                    {%- if not loop.last %} and{% endif %}
                {%- endfor %};

                insert into {{ target_relation.render() }} ({{ cols_csv }})
                select {{ cols_csv }}
                from {{ tmp_relation.render() }};
            {%- endcall -%}
        {%- else -%}
            {%- call statement('main') -%}
                select 1
            {%- endcall -%}
        {%- endif -%}
    {%- endif -%}

    {%- call statement('drop_tmp_after') -%}
        drop table if exists {{ tmp_relation.render() }}
    {%- endcall -%}

    {{ run_hooks(post_hooks, inside_transaction=True) }}

    {%- do persist_docs(target_relation, model) -%}
    {{ adapter.commit() }}
    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
