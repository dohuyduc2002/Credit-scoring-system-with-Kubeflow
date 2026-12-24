{{ config(unique_key=['sk_id_prev'], indexes=[{'columns': ['sk_id_prev'], 'unique': True}]) }}

with latest as (
    {{ latest_rows(source('bronze', 'previous_applications'), ['sk_id_prev']) | indent(4) }}
)

select
    sk_id_prev,
    sk_id_curr,
    name_contract_type,
    amt_annuity,
    amt_application,
    amt_credit,
    amt_down_payment,
    amt_goods_price,
    weekday_appr_process_start,
    hour_appr_process_start,
    flag_last_appl_per_contract,
    nflag_last_appl_in_day,
    rate_down_payment,
    rate_interest_primary,
    rate_interest_privileged,
    name_cash_loan_purpose,
    name_contract_status,
    days_decision,
    name_payment_type,
    code_reject_reason,
    name_type_suite,
    name_client_type,
    name_goods_category,
    name_portfolio,
    name_product_type,
    channel_type,
    sellerplace_area,
    name_seller_industry,
    cnt_payment,
    name_yield_group,
    product_combination,
    {{ null_if_sentinel('days_first_drawing') }},
    {{ null_if_sentinel('days_first_due') }},
    {{ null_if_sentinel('days_last_due_1st_version') }},
    {{ null_if_sentinel('days_last_due') }},
    {{ null_if_sentinel('days_termination') }},
    nflag_insured_on_approval,
    _batch_id,
    _ingested_at
from latest
