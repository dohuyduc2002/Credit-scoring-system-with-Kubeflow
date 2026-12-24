{{ config(indexes=[{'columns': ['sk_id_curr', 'valid_from'], 'unique': True}]) }}

with versions as (
    select
        *,
        row_number() over (partition by sk_id_curr order by dbt_valid_from) as version_number
    from {{ ref('snp_applicant') }}
)

select
    md5(sk_id_curr::text || '|' || version_number::text) as applicant_key,
    sk_id_curr,
    code_gender,
    flag_own_car,
    flag_own_realty,
    cnt_children::integer as cnt_children,
    cnt_fam_members,
    amt_income_total,
    name_income_type,
    name_education_type,
    name_family_status,
    name_housing_type,
    occupation_type,
    organization_type,
    -- The first version is valid since the application, not since it was loaded.
    case
        when version_number = 1 then application_date::timestamp at time zone 'UTC'
        else dbt_valid_from::timestamptz
    end as valid_from,
    dbt_valid_to::timestamptz as valid_to,
    dbt_valid_to is null as is_current
from versions
