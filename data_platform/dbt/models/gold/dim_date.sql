-- Also the MetricFlow time spine.
select
    day::date as date_day,
    extract(year from day)::integer as year,
    extract(quarter from day)::integer as quarter,
    extract(month from day)::integer as month,
    date_trunc('month', day)::date as month_start,
    extract(isodow from day)::integer as iso_day_of_week,
    extract(isodow from day) >= 6 as is_weekend
from generate_series(date '2000-01-01', date '2035-12-31', interval '1 day') as series (day)
