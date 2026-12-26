{% macro is_incremental() %}
    {% if not execute %}
        {{ return(false) }}
    {% else %}
        {% set relation = adapter.get_relation(this.database, this.schema, this.table) %}
        {% if relation is none or relation.type != 'table' or should_full_refresh() %}
            {{ return(false) }}
        {% elif model.config.materialized == 'incremental' %}
            {{ return(true) }}
        {% elif model.config.materialized == 'partitioned_incremental' %}
            {% set relkind_query %}
                select c.relkind::text
                from pg_catalog.pg_class as c
                inner join pg_catalog.pg_namespace as n
                    on c.relnamespace = n.oid
                where n.nspname = '{{ relation.schema }}'
                  and c.relname = '{{ relation.identifier }}'
            {% endset %}
            {% set relkind_res = run_query(relkind_query) %}
            {{ return(relkind_res.rows | length > 0 and relkind_res.rows[0][0] == 'p') }}
        {% else %}
            {{ return(false) }}
        {% endif %}
    {% endif %}
{% endmacro %}
