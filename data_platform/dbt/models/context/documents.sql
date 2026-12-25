{{ config(order_by='document_id') }}

{%- set columns = ['document_id', 'source_type', 'title', 'section', 'text'] %}

select
    concat('policy:', document_id) as document_id,
    'policy' as source_type,
    title,
    section,
    text,
    citation_url
from {{ source('bronze', 'policy_sections') }}
{%- for row in metric_documents() + model_documents() %}
union all
select
    {%- for value in row %}
    {{ dbt_context_engineering.str_literal(value) }} as {{ columns[loop.index0] }},
    {%- endfor %}
    '' as citation_url
{%- endfor %}
