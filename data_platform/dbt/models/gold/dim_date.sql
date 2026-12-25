-- Also the MetricFlow time spine.
{{ config(order_by=['date_day']) }}

with days as (
    select toDate32('2000-01-01') + toInt32(number) as day
    from numbers(dateDiff('day', toDate32('2000-01-01'), toDate32('2036-01-01')))
)

select
    cast(day, 'Date32') as date_day,
    cast(toYear(day), 'Int64') as year,
    cast(toQuarter(day), 'Int64') as quarter,
    cast(toMonth(day), 'Int64') as month,
    cast(day - (toDayOfMonth(day) - 1), 'Date32') as month_start,
    cast(toDayOfWeek(day), 'Int64') as iso_day_of_week,
    cast(toDayOfWeek(day) >= 6, 'Bool') as is_weekend
from days
