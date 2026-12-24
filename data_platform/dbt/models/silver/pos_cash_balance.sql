{{ config(unique_key=['sk_id_prev', 'months_balance'], indexes=[{'columns': ['sk_id_prev', 'months_balance'], 'unique': True}]) }}

with latest as (
    {{ latest_rows(source('bronze', 'pos_cash_balance'), ['sk_id_prev', 'months_balance']) | indent(4) }}
)

select
    sk_id_prev,
    sk_id_curr,
    months_balance,
    cnt_instalment,
    cnt_instalment_future,
    name_contract_status,
    sk_dpd,
    sk_dpd_def,
    _batch_id,
    _ingested_at
from latest
