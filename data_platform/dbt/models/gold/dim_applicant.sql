{{ config(order_by=['sk_id_curr', 'valid_from']) }}

with versions as (
    select
        *,
        row_number() over (partition by sk_id_curr order by dbt_valid_from) as version_number
    from {{ ref('snp_applicant') }}
)

select
    lower(hex(MD5(concat(toString(v.sk_id_curr), '|', toString(v.version_number)))))
        as applicant_key,
    v.sk_id_curr as sk_id_curr,
    v.code_gender as code_gender,
    v.flag_own_car as flag_own_car,
    v.flag_own_realty as flag_own_realty,
    cast(v.cnt_children, 'Nullable(Int64)') as cnt_children,
    v.cnt_fam_members as cnt_fam_members,
    v.amt_income_total as amt_income_total,
    v.name_income_type as name_income_type,
    v.name_education_type as name_education_type,
    v.name_family_status as name_family_status,
    v.name_housing_type as name_housing_type,
    v.occupation_type as occupation_type,
    v.organization_type as organization_type,
    -- The first version is valid since the application, not since it was loaded.
    cast(
        if(
            v.version_number = 1,
            toDateTime64(v.application_date, 6, 'UTC'),
            v.dbt_valid_from
        ),
        'DateTime64(6, \'UTC\')'
    ) as valid_from,
    cast(v.dbt_valid_to, 'Nullable(DateTime64(6, \'UTC\'))') as valid_to,
    cast(v.dbt_valid_to is null, 'Bool') as is_current
from versions as v
