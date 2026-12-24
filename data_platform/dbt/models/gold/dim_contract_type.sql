select
    md5(name_contract_type) as contract_type_key,
    name_contract_type
from (
    select name_contract_type from {{ ref('applications') }}
    union
    select name_contract_type from {{ ref('previous_applications') }}
) as contract_types
where name_contract_type is not null
