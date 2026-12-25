-- Recomputed from silver: the feature counts must equal the history known at application time.
with bureau as (
    select sk_id_curr, count() as known
    from {{ ref('bureau') }}
    where days_credit <= 0
    group by sk_id_curr
),

previous as (
    select sk_id_curr, count() as known
    from {{ ref('previous_applications') }}
    where days_decision <= 0
    group by sk_id_curr
)

select f.sk_id_curr
from {{ ref('feat_applicant_credit') }} as f
left join bureau as b on b.sk_id_curr = f.sk_id_curr
left join previous as p on p.sk_id_curr = f.sk_id_curr
where f.bureau_loan_count != ifNull(b.known, 0) or f.prev_application_count != ifNull(p.known, 0)
