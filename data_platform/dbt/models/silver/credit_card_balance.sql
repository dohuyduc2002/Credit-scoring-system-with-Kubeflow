{{ config(unique_key=['sk_id_prev', 'months_balance'], order_by=['sk_id_prev', 'months_balance']) }}

with latest as (
    {{ latest_rows(source('bronze', 'credit_card_balance'), ['sk_id_prev', 'months_balance']) | indent(4) }}
)

select
    latest.sk_id_prev as sk_id_prev,
    latest.sk_id_curr as sk_id_curr,
    latest.months_balance as months_balance,
    latest.amt_balance as amt_balance,
    latest.amt_credit_limit_actual as amt_credit_limit_actual,
    latest.amt_drawings_atm_current as amt_drawings_atm_current,
    latest.amt_drawings_current as amt_drawings_current,
    latest.amt_drawings_other_current as amt_drawings_other_current,
    latest.amt_drawings_pos_current as amt_drawings_pos_current,
    latest.amt_inst_min_regularity as amt_inst_min_regularity,
    latest.amt_payment_current as amt_payment_current,
    latest.amt_payment_total_current as amt_payment_total_current,
    latest.amt_receivable_principal as amt_receivable_principal,
    latest.amt_recivable as amt_recivable,
    latest.amt_total_receivable as amt_total_receivable,
    latest.cnt_drawings_atm_current as cnt_drawings_atm_current,
    latest.cnt_drawings_current as cnt_drawings_current,
    latest.cnt_drawings_other_current as cnt_drawings_other_current,
    latest.cnt_drawings_pos_current as cnt_drawings_pos_current,
    latest.cnt_instalment_mature_cum as cnt_instalment_mature_cum,
    latest.name_contract_status as name_contract_status,
    latest.sk_dpd as sk_dpd,
    latest.sk_dpd_def as sk_dpd_def,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
