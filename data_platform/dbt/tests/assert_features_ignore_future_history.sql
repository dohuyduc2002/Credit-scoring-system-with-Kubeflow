-- Recomputed from silver: the feature counts must equal the history known at application time.
with expected as (
    select
        a.sk_id_curr,
        (select count(*) from {{ ref('bureau') }} as b
         where b.sk_id_curr = a.sk_id_curr and b.days_credit <= 0) as bureau_count,
        (select count(*) from {{ ref('previous_applications') }} as p
         where p.sk_id_curr = a.sk_id_curr and p.days_decision <= 0) as previous_count
    from {{ ref('applications') }} as a
)

select f.sk_id_curr
from {{ ref('feat_applicant_credit') }} as f
inner join expected as e on e.sk_id_curr = f.sk_id_curr
where f.bureau_loan_count != e.bureau_count or f.prev_application_count != e.previous_count
