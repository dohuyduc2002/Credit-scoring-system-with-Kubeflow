{{ config(
    materialized='incremental',
    incremental_strategy='delete_insert',
    unique_key='installment_row_id',
    on_schema_change='fail',
    order_by=['sk_id_curr', 'installment_row_id'],
) }}

select
    i.installment_row_id as installment_row_id,
    i.sk_id_prev as sk_id_prev,
    i.sk_id_curr as sk_id_curr,
    cast(a.application_date + toInt32(assumeNotNull(i.days_instalment)), 'Date32') as due_date,
    cast(i.days_instalment, 'Int64') as days_instalment,
    cast(i.days_entry_payment, 'Nullable(Int64)') as days_entry_payment,
    i.amt_instalment as amt_instalment,
    i.amt_payment as amt_payment,
    -- Null when no payment date was recorded: unknown, not on time.
    cast(i.days_entry_payment > i.days_instalment, 'Nullable(Int64)') as is_late,
    i.amt_payment / nullIf(i.amt_instalment, 0) as payment_ratio,
    i._ingested_at as _ingested_at
from {{ ref('installments_payments') }} as i
inner join {{ ref('applications') }} as a on a.sk_id_curr = i.sk_id_curr
-- Point in time: due and, if paid, paid no later than the application.
where i.days_instalment <= 0
    and ifNull(i.days_entry_payment, 0) <= 0
{% if is_incremental() %}
    and i._ingested_at >= (select max(_ingested_at) - interval 1 day from {{ this }})
{% endif %}
