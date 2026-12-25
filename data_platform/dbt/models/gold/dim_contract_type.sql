{{ config(order_by=['name_contract_type']) }}

with contract_types as (
    select name_contract_type from {{ ref('applications') }}
    union distinct
    select name_contract_type from {{ ref('previous_applications') }}
)

select
    lower(hex(MD5(assumeNotNull(c.name_contract_type)))) as contract_type_key,
    cast(c.name_contract_type, 'String') as name_contract_type
from contract_types as c
where c.name_contract_type is not null
