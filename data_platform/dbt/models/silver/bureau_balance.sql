{{ config(unique_key=['sk_id_bureau', 'months_balance'], indexes=[{'columns': ['sk_id_bureau', 'months_balance'], 'unique': True}]) }}

with latest as (
    {{ latest_rows(source('bronze', 'bureau_balance'), ['sk_id_bureau', 'months_balance']) | indent(4) }}
)

select
    sk_id_bureau,
    months_balance,
    status,
    _batch_id,
    _ingested_at
from latest
