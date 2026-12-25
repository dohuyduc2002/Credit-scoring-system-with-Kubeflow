{{ config(unique_key='installment_row_id', order_by=['installment_row_id']) }}

-- Instalments have no natural key (a due instalment can be paid in several parts), so
-- only exact duplicates are removed.
with hashed as (
    select
        lower(hex(MD5(toString(tuple(sk_id_prev, sk_id_curr, num_instalment_version, num_instalment_number, days_instalment, days_entry_payment, amt_instalment, amt_payment))))) as installment_row_id,
        *
    from {{ source('bronze', 'installments_payments') }}
    {{ new_rows_only() }}
),

latest as (
    select *
    from hashed
    order by installment_row_id, _ingested_at desc, _batch_id desc
    limit 1 by installment_row_id
)

select
    latest.installment_row_id as installment_row_id,
    latest.sk_id_prev as sk_id_prev,
    latest.sk_id_curr as sk_id_curr,
    latest.num_instalment_version as num_instalment_version,
    latest.num_instalment_number as num_instalment_number,
    latest.days_instalment as days_instalment,
    latest.days_entry_payment as days_entry_payment,
    latest.amt_instalment as amt_instalment,
    latest.amt_payment as amt_payment,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
