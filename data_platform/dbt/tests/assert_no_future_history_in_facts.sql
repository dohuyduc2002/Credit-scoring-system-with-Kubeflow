select 'bureau' as fact, sk_id_bureau::text as id
from {{ ref('fct_bureau_credits') }}
where days_credit > 0
union all
select 'installments', installment_row_id
from {{ ref('fct_installments') }}
where days_instalment > 0 or days_entry_payment > 0
