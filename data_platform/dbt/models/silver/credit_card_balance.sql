{{ config(unique_key=['sk_id_prev', 'months_balance'], indexes=[{'columns': ['sk_id_prev', 'months_balance'], 'unique': True}]) }}

with latest as (
    {{ latest_rows(source('bronze', 'credit_card_balance'), ['sk_id_prev', 'months_balance']) | indent(4) }}
)

select
    sk_id_prev,
    sk_id_curr,
    months_balance,
    amt_balance,
    amt_credit_limit_actual,
    amt_drawings_atm_current,
    amt_drawings_current,
    amt_drawings_other_current,
    amt_drawings_pos_current,
    amt_inst_min_regularity,
    amt_payment_current,
    amt_payment_total_current,
    amt_receivable_principal,
    amt_recivable,
    amt_total_receivable,
    cnt_drawings_atm_current,
    cnt_drawings_current,
    cnt_drawings_other_current,
    cnt_drawings_pos_current,
    cnt_instalment_mature_cum,
    name_contract_status,
    sk_dpd,
    sk_dpd_def,
    _batch_id,
    _ingested_at
from latest
