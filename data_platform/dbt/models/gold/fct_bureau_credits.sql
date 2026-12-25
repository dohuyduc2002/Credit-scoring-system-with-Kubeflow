{{ config(
    materialized='incremental',
    incremental_strategy='delete_insert',
    unique_key='sk_id_bureau',
    on_schema_change='fail',
    order_by=['sk_id_curr', 'sk_id_bureau'],
) }}

select
    b.sk_id_bureau as sk_id_bureau,
    b.sk_id_curr as sk_id_curr,
    a.application_date as application_date,
    cast(a.application_date + toInt32(b.days_credit), 'Date32') as credit_date,
    cast(b.days_credit, 'Int64') as days_credit,
    b.credit_active as credit_active,
    b.credit_type as credit_type,
    b.amt_credit_sum as amt_credit_sum,
    b.amt_credit_sum_debt as amt_credit_sum_debt,
    b.amt_credit_sum_overdue as amt_credit_sum_overdue,
    b._ingested_at as _ingested_at
from {{ ref('bureau') }} as b
inner join {{ ref('applications') }} as a on a.sk_id_curr = b.sk_id_curr
-- Point in time: nothing that happened after the application.
where b.days_credit <= 0
{% if is_incremental() %}
    and b._ingested_at >= (select max(_ingested_at) - interval 1 day from {{ this }})
{% endif %}
