{#- The searchable table: the package's common shape, plus what a search returns and filters on. -#}
{{ config(order_by='source_id') }}

{%- set sources = [] %}
{%- for source_type in ['policy', 'metric', 'model'] %}
    {%- do sources.append({
        'relation': "(select * from " ~ ref('chunk_embeddings') ~ " where source_type = '" ~ source_type ~ "')",
        'source_type': source_type,
        'source_id': 'chunk_id',
        'account_key': "''",
        'text': 'chunk_text',
        'embedding': 'embedding',
        'timestamp': "toDateTime('1970-01-01 00:00:00')",
        'citation_url': 'citation_url',
        'classification': "''",
    }) %}
{%- endfor %}

with kb as (
    {{ dbt_context_engineering.knowledge_base(sources) }}
)

select
    kb.source_type as source_type,
    kb.source_id as source_id,
    kb.account_key as account_key,
    kb.text as text,
    kb.embedding as embedding,
    kb.ts as ts,
    kb.citation_url as citation_url,
    kb.classification as classification,
    kb.source_key as source_key,
    kb.content_hash as content_hash,
    e.title as title,
    e.embedding_model as embedding_model,
    e.embedding_fn_fingerprint as embedding_fn_fingerprint
from kb
inner join {{ ref('chunk_embeddings') }} as e on kb.source_id = e.chunk_id
