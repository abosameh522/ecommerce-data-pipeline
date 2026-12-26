{% macro ensure_monthly_partitions(parent_relation, source_sql, partition_column) %}
    {%- if execute -%}
        {%- set months_query -%}
            select distinct
                to_char(date_trunc('month', {{ partition_column }})::date, 'YYYY') as part_year,
                to_char(date_trunc('month', {{ partition_column }})::date, 'MM') as part_month,
                date_trunc('month', {{ partition_column }})::date as month_start,
                (date_trunc('month', {{ partition_column }})::date + interval '1 month')::date as month_end
            from ({{ source_sql }}) as _partition_src
            where {{ partition_column }} is not null
            order by month_start
        {%- endset -%}

        {%- set result = run_query(months_query) -%}
        {%- set parent_ident = parent_relation.render() -%}
        {%- for row in result.rows -%}
            {%- set child_name = parent_relation.identifier ~ '_y' ~ row[0] ~ 'm' ~ row[1] -%}
            {%- set month_start = row[2] -%}
            {%- set month_end = row[3] -%}
            {%- set ddl -%}
                create table if not exists {{ adapter.quote(parent_relation.schema) }}.{{ adapter.quote(child_name) }}
                partition of {{ parent_ident }}
                for values from ('{{ month_start }}') to ('{{ month_end }}')
            {%- endset -%}
            {%- do run_query(ddl) -%}
        {%- endfor -%}
    {%- endif -%}
{% endmacro %}
