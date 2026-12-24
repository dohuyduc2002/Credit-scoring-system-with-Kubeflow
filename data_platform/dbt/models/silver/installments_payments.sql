{{ config(unique_key='installment_row_id', indexes=[{'columns': ['installment_row_id'], 'unique': True}]) }}

with hashed as (
    select
        md5(row(sk_id_prev, sk_id_curr, num_instalment_version, num_instalment_number, days_instalment, days_entry_payment, amt_instalment, amt_payment)::text) as installment_row_id,
        *
    from {{ source('bronze', 'installments_payments') }}
    {% if is_incremental() %}
    where _ingested_at >= (select max(_ingested_at) - interval '1 day' from {{ this }})
    {% endif %}
)

select distinct on (installment_row_id)
    installment_row_id,
    sk_id_prev,
    sk_id_curr,
    num_instalment_version,
    num_instalment_number,
    days_instalment,
    days_entry_payment,
    amt_instalment,
    amt_payment,
    _batch_id,
    _ingested_at
from hashed
order by installment_row_id, _ingested_at desc, _batch_id desc
