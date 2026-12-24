{{ config(unique_key=['sk_id_bureau'], indexes=[{'columns': ['sk_id_bureau'], 'unique': True}]) }}

with latest as (
    {{ latest_rows(source('bronze', 'bureau'), ['sk_id_bureau']) | indent(4) }}
)

select
    sk_id_curr,
    sk_id_bureau,
    credit_active,
    credit_currency,
    days_credit,
    credit_day_overdue,
    days_credit_enddate,
    days_enddate_fact,
    amt_credit_max_overdue,
    cnt_credit_prolong,
    amt_credit_sum,
    amt_credit_sum_debt,
    amt_credit_sum_limit,
    amt_credit_sum_overdue,
    credit_type,
    days_credit_update,
    amt_annuity,
    _batch_id,
    _ingested_at
from latest
