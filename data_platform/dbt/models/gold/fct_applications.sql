{{ config(order_by=['application_date', 'sk_id_curr']) }}

select
    a.sk_id_curr as sk_id_curr,
    a.application_date as application_date,
    cast(lower(hex(MD5(a.name_contract_type))), 'Nullable(String)') as contract_type_key,
    a.name_contract_type as name_contract_type,
    a.name_income_type as name_income_type,
    a.code_gender as code_gender,
    a.target as target,
    a.amt_income_total as amt_income_total,
    a.amt_credit as amt_credit,
    a.amt_annuity as amt_annuity,
    a.amt_goods_price as amt_goods_price,
    a.amt_credit / nullIf(a.amt_income_total, 0) as credit_income_ratio,
    a._ingested_at as _ingested_at
from {{ ref('applications') }} as a
