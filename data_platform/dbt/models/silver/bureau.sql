{{ config(unique_key='sk_id_bureau', order_by=['sk_id_bureau']) }}

with latest as (
    {{ latest_rows(source('bronze', 'bureau'), ['sk_id_bureau']) | indent(4) }}
)

select
    latest.sk_id_curr as sk_id_curr,
    latest.sk_id_bureau as sk_id_bureau,
    latest.credit_active as credit_active,
    latest.credit_currency as credit_currency,
    latest.days_credit as days_credit,
    latest.credit_day_overdue as credit_day_overdue,
    latest.days_credit_enddate as days_credit_enddate,
    latest.days_enddate_fact as days_enddate_fact,
    latest.amt_credit_max_overdue as amt_credit_max_overdue,
    latest.cnt_credit_prolong as cnt_credit_prolong,
    latest.amt_credit_sum as amt_credit_sum,
    latest.amt_credit_sum_debt as amt_credit_sum_debt,
    latest.amt_credit_sum_limit as amt_credit_sum_limit,
    latest.amt_credit_sum_overdue as amt_credit_sum_overdue,
    latest.credit_type as credit_type,
    latest.days_credit_update as days_credit_update,
    latest.amt_annuity as amt_annuity,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
