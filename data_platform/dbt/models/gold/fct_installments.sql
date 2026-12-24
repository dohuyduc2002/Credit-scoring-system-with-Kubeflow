{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='installment_row_id',
    on_schema_change='fail',
    indexes=[{'columns': ['installment_row_id'], 'unique': True}, {'columns': ['sk_id_curr']}],
) }}

select
    i.installment_row_id,
    i.sk_id_prev,
    i.sk_id_curr,
    a.application_date + i.days_instalment::integer as due_date,
    i.days_instalment::integer as days_instalment,
    i.days_entry_payment::integer as days_entry_payment,
    i.amt_instalment,
    i.amt_payment,
    -- Null when no payment date was recorded: unknown, not on time.
    case
        when i.days_entry_payment is not null then (i.days_entry_payment > i.days_instalment)::integer
    end as is_late,
    i.amt_payment / nullif(i.amt_instalment, 0) as payment_ratio,
    i._ingested_at
from {{ ref('installments_payments') }} as i
inner join {{ ref('applications') }} as a on a.sk_id_curr = i.sk_id_curr
-- Point in time: due and, if paid, paid no later than the application.
where i.days_instalment <= 0
    and coalesce(i.days_entry_payment, 0) <= 0
{% if is_incremental() %}
    and i._ingested_at >= (select max(_ingested_at) - interval '1 day' from {{ this }})
{% endif %}
