{#- A table, not incremental: dbt-clickhouse calls the strategy delete_insert, chunk() accepts only
    'delete+insert', and rebuilding costs no model calls. -#}
{{ config(order_by='chunk_id') }}

with packed as (
    {{ dbt_context_engineering.chunk(
        ref('sentences'), 'sentence_id', 'sentence_index', 'sentence_text',
        partition_column='document_id', join_separator=' ') }}
),

labelled as (
    {{ dbt_context_engineering.attach_metadata(
        'packed', ref('documents'), 'document_id',
        ['source_type', 'title', 'section', 'citation_url']) }}
)

select
    assumeNotNull(labelled.chunk_id) as chunk_id,
    assumeNotNull(labelled.partition_key) as document_id,
    toUInt64(assumeNotNull(labelled.chunk_seq)) as chunk_seq,
    labelled.source_rows as source_rows,
    assumeNotNull(labelled.chunk_text) as chunk_text,
    documents.text as source_text,
    toUInt32(labelled.token_estimate) as token_estimate,
    CAST(assumeNotNull(packed.exceeds_target), 'Bool') as exceeds_target,
    assumeNotNull(labelled.source_type) as source_type,
    assumeNotNull(labelled.title) as title,
    assumeNotNull(labelled.section) as section,
    assumeNotNull(labelled.citation_url) as citation_url,
    assumeNotNull(labelled.content_hash) as content_hash
from labelled
inner join packed on labelled.chunk_id = packed.chunk_id
inner join {{ ref('documents') }} as documents on labelled.partition_key = documents.document_id
