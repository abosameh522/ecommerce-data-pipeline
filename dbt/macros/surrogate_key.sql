{% macro surrogate_key(field_list) -%}
    {%- set expressions = [] -%}
    {%- for field in field_list -%}
        {%- do expressions.append("coalesce(cast(" ~ field ~ " as text), '_dbt_null_')") -%}
    {%- endfor -%}
    md5({{ expressions | join(" || '|' || ") }})
{%- endmacro %}
