with date_spine as (
    select gs::date as full_date
    from generate_series(
        '{{ var("dim_date_start", "2016-01-01") }}'::date,
        '{{ var("dim_date_end", "2030-12-31") }}'::date,
        interval '1 day'
    ) as gs
)

select
    to_char(full_date, 'YYYYMMDD')::integer as date_key,
    full_date,
    extract(year from full_date)::integer as year,  -- noqa: RF04
    extract(quarter from full_date)::integer as quarter,  -- noqa: RF04
    extract(month from full_date)::integer as month,  -- noqa: RF04
    trim(to_char(full_date, 'Month'))::text as month_name,
    extract(week from full_date)::integer as week_of_year,
    extract(day from full_date)::integer as day_of_month,
    extract(isodow from full_date)::integer as day_of_week,
    (extract(isodow from full_date)::integer in (6, 7)) as is_weekend
from date_spine
order by full_date
