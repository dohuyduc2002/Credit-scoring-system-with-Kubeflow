{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='sk_id_bureau',
    on_schema_change='fail',
    indexes=[{'columns': ['sk_id_bureau'], 'unique': True}, {'columns': ['sk_id_curr']}],
) }}

select
    b.sk_id_bureau,
    b.sk_id_curr,
    a.application_date,
    a.application_date + b.days_credit::integer as credit_date,
    b.days_credit::integer as days_credit,
    b.credit_active,
    b.credit_type,
    b.amt_credit_sum,
    b.amt_credit_sum_debt,
    b.amt_credit_sum_overdue,
    b._ingested_at
from {{ ref('bureau') }} as b
inner join {{ ref('applications') }} as a on a.sk_id_curr = b.sk_id_curr
-- Point in time: nothing that happened after the application.
where b.days_credit <= 0
{% if is_incremental() %}
    and b._ingested_at >= (select max(_ingested_at) - interval '1 day' from {{ this }})
{% endif %}
