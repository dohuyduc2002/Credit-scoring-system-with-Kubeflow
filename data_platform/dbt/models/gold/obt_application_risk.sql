-- One wide row per application for dashboards.
{{ config(order_by=['application_date', 'sk_id_curr']) }}

select
    f.sk_id_curr as sk_id_curr,
    cast(toDate32(f.event_timestamp), 'Date32') as application_date,
    f.target as target,
    f.name_contract_type as name_contract_type,
    f.code_gender as code_gender,
    f.name_income_type as name_income_type,
    f.name_education_type as name_education_type,
    f.name_family_status as name_family_status,
    f.name_housing_type as name_housing_type,
    f.occupation_type as occupation_type,
    f.organization_type as organization_type,
    f.age_years as age_years,
    f.amt_income_total as amt_income_total,
    f.amt_credit as amt_credit,
    f.amt_annuity as amt_annuity,
    f.credit_income_ratio as credit_income_ratio,
    f.annuity_income_ratio as annuity_income_ratio,
    f.ext_source_mean as ext_source_mean,
    cast(
        multiIf(
            f.ext_source_mean is null, 'unknown',
            f.ext_source_mean < 0.35, 'high',
            f.ext_source_mean < 0.65, 'medium',
            'low'
        ),
        'String'
    ) as external_risk_band,
    f.bureau_loan_count as bureau_loan_count,
    f.bureau_overdue_sum as bureau_overdue_sum,
    f.prev_refused_count as prev_refused_count,
    f.inst_late_payment_rate as inst_late_payment_rate
from {{ ref('feat_applicant_credit') }} as f
