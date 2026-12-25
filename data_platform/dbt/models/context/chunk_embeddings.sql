{#- Only new or changed chunks are embedded; a new embedding_model embeds all of them again.
    The pre-hook is the package's ceiling on a batch, the post-hook removes deleted chunks. -#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete_insert',
    unique_key='chunk_id',
    on_schema_change='fail',
    order_by='chunk_id',
    full_refresh=var('allow_full_reembed'),
    pre_hook="{{ dbt_context_engineering.guard_batch(ref('chunks'), 'chunk_text', filter=embedding_delta()) }}",
    post_hook="delete from {{ this }} where chunk_id not in (select chunk_id from {{ ref('chunks') }})"
) }}

{%- set delta = embedding_delta() %}

select
    chunk_id,
    source_type,
    title,
    section,
    chunk_text,
    citation_url,
    content_hash,
    '{{ var("embedding_model") }}' as embedding_model,
    '{{ dbt_context_engineering.embedding_fn_fingerprint() }}' as embedding_fn_fingerprint,
    {{ dbt_context_engineering.embed("concat(title, ' ', section, ' ', chunk_text)") }} as embedding
from {{ ref('chunks') }}
{%- if delta %}
where {{ delta }}
{%- endif %}
