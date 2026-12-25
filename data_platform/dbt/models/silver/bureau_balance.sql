{{ config(unique_key=['sk_id_bureau', 'months_balance'], order_by=['sk_id_bureau', 'months_balance']) }}

with latest as (
    {{ latest_rows(source('bronze', 'bureau_balance'), ['sk_id_bureau', 'months_balance']) | indent(4) }}
)

select
    latest.sk_id_bureau as sk_id_bureau,
    latest.months_balance as months_balance,
    latest.status as status,
    latest._batch_id as _batch_id,
    latest._ingested_at as _ingested_at
from latest
