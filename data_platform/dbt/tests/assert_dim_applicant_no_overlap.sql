with ordered as (
    select
        sk_id_curr,
        valid_from,
        valid_to,
        is_current,
        lead(valid_from) over (partition by sk_id_curr order by valid_from) as next_from
    from {{ ref('dim_applicant') }}
)

select sk_id_curr
from ordered
where (next_from is not null and (valid_to is null or valid_to > next_from))
    or valid_to <= valid_from
union all
select sk_id_curr
from {{ ref('dim_applicant') }}
group by sk_id_curr
having count(*) filter (where is_current) != 1
