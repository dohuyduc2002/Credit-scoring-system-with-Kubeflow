{{ config(unique_key=['sk_id_prev', 'months_balance'], order_by=['sk_id_prev', 'months_balance']) }}

with latest as (
    {{ latest_rows(source('bronze', 'pos_cash_balance'), ['sk_id_prev', 'months_balance']) | indent(4) }}
)

select
    latest.sk_id_prev as sk_id_prev,
    latest.sk_id_curr as sk_id_curr,
    latest.months_balance as months_balance,
    latest.cnt_instalment as cnt_instalment,
    latest.cnt_instalment_future as cnt_instalment_future,
    latest.name_contract_status as name_contract_status,
    latest.sk_dpd as sk_dpd,
    latest.sk_dpd_def as sk_dpd_def,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
