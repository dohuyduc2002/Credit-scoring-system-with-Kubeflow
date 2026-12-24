{{ config(indexes=[{'columns': ['sk_id_curr'], 'unique': True}]) }}

select
    sk_id_curr,
    application_date,
    md5(name_contract_type) as contract_type_key,
    name_contract_type,
    name_income_type,
    code_gender,
    target::integer as target,
    amt_income_total,
    amt_credit,
    amt_annuity,
    amt_goods_price,
    amt_credit / nullif(amt_income_total, 0) as credit_income_ratio,
    _ingested_at
from {{ ref('applications') }}
