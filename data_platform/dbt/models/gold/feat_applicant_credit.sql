-- Feast's offline source: point-in-time reads go by entity key, then event time.
{{ config(order_by=['sk_id_curr', 'event_timestamp']) }}

with bureau as (
    select
        sk_id_curr,
        count() as bureau_loan_count,
        countIf(credit_active = 'Active') as bureau_active_count,
        {{ stable_sum('amt_credit_sum') }} as bureau_credit_sum,
        {{ stable_sum('amt_credit_sum_debt') }} as bureau_debt_sum,
        {{ stable_sum('amt_credit_sum_overdue') }} as bureau_overdue_sum,
        max(days_credit) as bureau_days_credit_max,
        max(_ingested_at) as ingested_at
    from {{ ref('fct_bureau_credits') }}
    group by sk_id_curr
),

previous as (
    select
        sk_id_curr,
        count() as prev_application_count,
        countIf(name_contract_status = 'Refused') as prev_refused_count,
        avg(name_contract_status = 'Approved') as prev_approved_rate,
        max(_ingested_at) as ingested_at
    from {{ ref('previous_applications') }}
    where days_decision <= 0
    group by sk_id_curr
),

installments as (
    select
        sk_id_curr,
        avg(is_late) as inst_late_payment_rate,
        {{ stable_avg('payment_ratio') }} as inst_payment_ratio_mean,
        max(_ingested_at) as ingested_at
    from {{ ref('fct_installments') }}
    group by sk_id_curr
),

pos as (
    select sk_id_curr, max(sk_dpd) as pos_dpd_max, max(_ingested_at) as ingested_at
    from {{ ref('pos_cash_balance') }}
    where months_balance <= 0
    group by sk_id_curr
),

cards as (
    select
        sk_id_curr,
        {{ stable_avg('amt_balance / nullIf(amt_credit_limit_actual, 0)') }} as cc_utilization_avg,
        max(_ingested_at) as ingested_at
    from {{ ref('credit_card_balance') }}
    where months_balance <= 0
    group by sk_id_curr
)

-- Column order and types are the feature contract.
select
    cast(a.sk_id_curr, 'Int64') as sk_id_curr,
    cast(toDateTime64(a.application_date, 6, 'UTC'), 'DateTime64(6, \'UTC\')') as event_timestamp,
    cast(greatest(
            a._ingested_at, bureau.ingested_at, previous.ingested_at,
            installments.ingested_at, pos.ingested_at, cards.ingested_at
        ), 'DateTime64(6, \'UTC\')') as created_at,
    cast(a.target, 'Nullable(Int64)') as target,
    cast(a.amt_income_total, 'Nullable(Float64)') as amt_income_total,
    cast(a.amt_credit, 'Nullable(Float64)') as amt_credit,
    cast(a.amt_annuity, 'Nullable(Float64)') as amt_annuity,
    cast(a.amt_goods_price, 'Nullable(Float64)') as amt_goods_price,
    cast(a.cnt_children, 'Nullable(Float64)') as cnt_children,
    cast(a.cnt_fam_members, 'Nullable(Float64)') as cnt_fam_members,
    cast(a.region_population_relative, 'Nullable(Float64)') as region_population_relative,
    cast(a.region_rating_client, 'Nullable(Float64)') as region_rating_client,
    cast(-a.days_birth / 365.25, 'Nullable(Float64)') as age_years,
    cast(-a.days_employed / 365.25, 'Nullable(Float64)') as employed_years,
    cast(-a.days_registration / 365.25, 'Nullable(Float64)') as registration_years,
    cast(-a.days_id_publish / 365.25, 'Nullable(Float64)') as id_publish_years,
    cast(a.own_car_age, 'Nullable(Float64)') as own_car_age,
    cast(a.ext_source_1, 'Nullable(Float64)') as ext_source_1,
    cast(a.ext_source_2, 'Nullable(Float64)') as ext_source_2,
    cast(a.ext_source_3, 'Nullable(Float64)') as ext_source_3,
    cast((ifNull(a.ext_source_1, 0) + ifNull(a.ext_source_2, 0) + ifNull(a.ext_source_3, 0))
        / nullIf(
            isNotNull(a.ext_source_1) + isNotNull(a.ext_source_2) + isNotNull(a.ext_source_3), 0
        ), 'Nullable(Float64)') as ext_source_mean,
    cast(a.amt_credit / nullIf(a.amt_income_total, 0), 'Nullable(Float64)') as credit_income_ratio,
    cast(a.amt_annuity / nullIf(a.amt_income_total, 0), 'Nullable(Float64)') as annuity_income_ratio,
    cast(a.amt_credit / nullIf(a.amt_goods_price, 0), 'Nullable(Float64)') as credit_goods_ratio,
    cast(ifNull(bureau.bureau_loan_count, 0), 'Float64') as bureau_loan_count,
    cast(ifNull(bureau.bureau_active_count, 0), 'Float64') as bureau_active_count,
    cast(ifNull(bureau.bureau_credit_sum, 0), 'Float64') as bureau_credit_sum,
    cast(ifNull(bureau.bureau_debt_sum, 0), 'Float64') as bureau_debt_sum,
    cast(ifNull(bureau.bureau_overdue_sum, 0), 'Float64') as bureau_overdue_sum,
    cast(bureau.bureau_days_credit_max, 'Nullable(Float64)') as bureau_days_credit_max,
    cast(ifNull(previous.prev_application_count, 0), 'Float64') as prev_application_count,
    cast(ifNull(previous.prev_refused_count, 0), 'Float64') as prev_refused_count,
    cast(previous.prev_approved_rate, 'Nullable(Float64)') as prev_approved_rate,
    cast(installments.inst_late_payment_rate, 'Nullable(Float64)') as inst_late_payment_rate,
    cast(installments.inst_payment_ratio_mean, 'Nullable(Float64)') as inst_payment_ratio_mean,
    cast(pos.pos_dpd_max, 'Nullable(Float64)') as pos_dpd_max,
    cast(cards.cc_utilization_avg, 'Nullable(Float64)') as cc_utilization_avg,
    cast(a.name_contract_type, 'Nullable(String)') as name_contract_type,
    cast(a.code_gender, 'Nullable(String)') as code_gender,
    cast(a.flag_own_car, 'Nullable(String)') as flag_own_car,
    cast(a.flag_own_realty, 'Nullable(String)') as flag_own_realty,
    cast(a.name_income_type, 'Nullable(String)') as name_income_type,
    cast(a.name_education_type, 'Nullable(String)') as name_education_type,
    cast(a.name_family_status, 'Nullable(String)') as name_family_status,
    cast(a.name_housing_type, 'Nullable(String)') as name_housing_type,
    cast(a.occupation_type, 'Nullable(String)') as occupation_type,
    cast(a.organization_type, 'Nullable(String)') as organization_type
from {{ ref('applications') }} as a
left join bureau on bureau.sk_id_curr = a.sk_id_curr
left join previous on previous.sk_id_curr = a.sk_id_curr
left join installments on installments.sk_id_curr = a.sk_id_curr
left join pos on pos.sk_id_curr = a.sk_id_curr
left join cards on cards.sk_id_curr = a.sk_id_curr
