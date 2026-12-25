{{ config(unique_key='sk_id_prev', order_by=['sk_id_prev']) }}

with latest as (
    {{ latest_rows(source('bronze', 'previous_applications'), ['sk_id_prev']) | indent(4) }}
)

select
    latest.sk_id_prev as sk_id_prev,
    latest.sk_id_curr as sk_id_curr,
    latest.name_contract_type as name_contract_type,
    latest.amt_annuity as amt_annuity,
    latest.amt_application as amt_application,
    latest.amt_credit as amt_credit,
    latest.amt_down_payment as amt_down_payment,
    latest.amt_goods_price as amt_goods_price,
    latest.weekday_appr_process_start as weekday_appr_process_start,
    latest.hour_appr_process_start as hour_appr_process_start,
    latest.flag_last_appl_per_contract as flag_last_appl_per_contract,
    latest.nflag_last_appl_in_day as nflag_last_appl_in_day,
    latest.rate_down_payment as rate_down_payment,
    latest.rate_interest_primary as rate_interest_primary,
    latest.rate_interest_privileged as rate_interest_privileged,
    latest.name_cash_loan_purpose as name_cash_loan_purpose,
    latest.name_contract_status as name_contract_status,
    latest.days_decision as days_decision,
    latest.name_payment_type as name_payment_type,
    latest.code_reject_reason as code_reject_reason,
    latest.name_type_suite as name_type_suite,
    latest.name_client_type as name_client_type,
    latest.name_goods_category as name_goods_category,
    latest.name_portfolio as name_portfolio,
    latest.name_product_type as name_product_type,
    latest.channel_type as channel_type,
    latest.sellerplace_area as sellerplace_area,
    latest.name_seller_industry as name_seller_industry,
    latest.cnt_payment as cnt_payment,
    latest.name_yield_group as name_yield_group,
    latest.product_combination as product_combination,
    {{ null_if_sentinel('days_first_drawing') }},
    {{ null_if_sentinel('days_first_due') }},
    {{ null_if_sentinel('days_last_due_1st_version') }},
    {{ null_if_sentinel('days_last_due') }},
    {{ null_if_sentinel('days_termination') }},
    latest.nflag_insured_on_approval as nflag_insured_on_approval,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
