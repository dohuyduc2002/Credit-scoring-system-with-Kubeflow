-- One wide row per application for dashboards.
{{ config(indexes=[{'columns': ['sk_id_curr'], 'unique': True}]) }}

select
    f.sk_id_curr,
    f.event_timestamp::date as application_date,
    f.target,
    f.name_contract_type,
    f.code_gender,
    f.name_income_type,
    f.name_education_type,
    f.name_family_status,
    f.name_housing_type,
    f.occupation_type,
    f.organization_type,
    f.age_years,
    f.amt_income_total,
    f.amt_credit,
    f.amt_annuity,
    f.credit_income_ratio,
    f.annuity_income_ratio,
    f.ext_source_mean,
    case
        when f.ext_source_mean is null then 'unknown'
        when f.ext_source_mean < 0.35 then 'high'
        when f.ext_source_mean < 0.65 then 'medium'
        else 'low'
    end as external_risk_band,
    f.bureau_loan_count,
    f.bureau_overdue_sum,
    f.prev_refused_count,
    f.inst_late_payment_rate
from {{ ref('feat_applicant_credit') }} as f
