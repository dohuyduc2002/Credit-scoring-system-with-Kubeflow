{{ config(indexes=[{'columns': ['sk_id_curr'], 'unique': True}, {'columns': ['event_timestamp']}]) }}

with bureau as (
    select
        sk_id_curr,
        count(*) as bureau_loan_count,
        count(*) filter (where credit_active = 'Active') as bureau_active_count,
        sum(amt_credit_sum) as bureau_credit_sum,
        sum(amt_credit_sum_debt) as bureau_debt_sum,
        sum(amt_credit_sum_overdue) as bureau_overdue_sum,
        max(days_credit) as bureau_days_credit_max,
        max(_ingested_at) as ingested_at
    from {{ ref('fct_bureau_credits') }}
    group by sk_id_curr
),

previous as (
    select
        sk_id_curr,
        count(*) as prev_application_count,
        count(*) filter (where name_contract_status = 'Refused') as prev_refused_count,
        avg((name_contract_status = 'Approved')::integer) as prev_approved_rate,
        max(_ingested_at) as ingested_at
    from {{ ref('previous_applications') }}
    where days_decision <= 0
    group by sk_id_curr
),

installments as (
    select
        sk_id_curr,
        avg(is_late) as inst_late_payment_rate,
        avg(payment_ratio) as inst_payment_ratio_mean,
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
        avg(amt_balance / nullif(amt_credit_limit_actual, 0)) as cc_utilization_avg,
        max(_ingested_at) as ingested_at
    from {{ ref('credit_card_balance') }}
    where months_balance <= 0
    group by sk_id_curr
)

select
    a.sk_id_curr,
    a.application_date::timestamp at time zone 'UTC' as event_timestamp,
    -- When the newest contributing record arrived, so rebuilds do not change it.
    greatest(
        a._ingested_at, bureau.ingested_at, previous.ingested_at,
        installments.ingested_at, pos.ingested_at, cards.ingested_at
    ) as created_at,
    a.target::integer as target,
    a.amt_income_total,
    a.amt_credit,
    a.amt_annuity,
    a.amt_goods_price,
    a.cnt_children::double precision as cnt_children,
    a.cnt_fam_members,
    a.region_population_relative,
    a.region_rating_client::double precision as region_rating_client,
    (-a.days_birth / 365.25)::double precision as age_years,
    (-a.days_employed / 365.25)::double precision as employed_years,
    (-a.days_registration / 365.25)::double precision as registration_years,
    (-a.days_id_publish / 365.25)::double precision as id_publish_years,
    a.own_car_age,
    a.ext_source_1,
    a.ext_source_2,
    a.ext_source_3,
    (coalesce(a.ext_source_1, 0) + coalesce(a.ext_source_2, 0) + coalesce(a.ext_source_3, 0))
    / nullif(num_nonnulls(a.ext_source_1, a.ext_source_2, a.ext_source_3), 0) as ext_source_mean,
    a.amt_credit / nullif(a.amt_income_total, 0) as credit_income_ratio,
    a.amt_annuity / nullif(a.amt_income_total, 0) as annuity_income_ratio,
    a.amt_credit / nullif(a.amt_goods_price, 0) as credit_goods_ratio,
    coalesce(bureau.bureau_loan_count, 0)::double precision as bureau_loan_count,
    coalesce(bureau.bureau_active_count, 0)::double precision as bureau_active_count,
    coalesce(bureau.bureau_credit_sum, 0)::double precision as bureau_credit_sum,
    coalesce(bureau.bureau_debt_sum, 0)::double precision as bureau_debt_sum,
    coalesce(bureau.bureau_overdue_sum, 0)::double precision as bureau_overdue_sum,
    bureau.bureau_days_credit_max::double precision as bureau_days_credit_max,
    coalesce(previous.prev_application_count, 0)::double precision as prev_application_count,
    coalesce(previous.prev_refused_count, 0)::double precision as prev_refused_count,
    previous.prev_approved_rate::double precision as prev_approved_rate,
    installments.inst_late_payment_rate::double precision as inst_late_payment_rate,
    installments.inst_payment_ratio_mean::double precision as inst_payment_ratio_mean,
    pos.pos_dpd_max::double precision as pos_dpd_max,
    cards.cc_utilization_avg::double precision as cc_utilization_avg,
    a.name_contract_type,
    a.code_gender,
    a.flag_own_car,
    a.flag_own_realty,
    a.name_income_type,
    a.name_education_type,
    a.name_family_status,
    a.name_housing_type,
    a.occupation_type,
    a.organization_type
from {{ ref('applications') }} as a
left join bureau on bureau.sk_id_curr = a.sk_id_curr
left join previous on previous.sk_id_curr = a.sk_id_curr
left join installments on installments.sk_id_curr = a.sk_id_curr
left join pos on pos.sk_id_curr = a.sk_id_curr
left join cards on cards.sk_id_curr = a.sk_id_curr
