{#- The query of search_context (data_platform/semantic/search.py), compiled once when semantic-mcp
    starts. The question, filter and limit are ClickHouse query parameters, never part of the SQL. -#}
{#- An analysis defaults to 'view', which embed() refuses; here it embeds one question per search. -#}
{{ config(materialized='table') }}
{{ dbt_context_engineering.vector_search(
    ref('knowledge_base'), 'embedding',
    dbt_context_engineering.embed('{question:String}'),
    top_k='{limit:UInt8}',
    id_column='source_id',
    select_columns=['source_type', 'title', 'text', 'citation_url'],
    filter="has({source_types:Array(String)}, source_type) and embedding_fn_fingerprint = '"
        ~ dbt_context_engineering.embedding_fn_fingerprint() ~ "'") }}
