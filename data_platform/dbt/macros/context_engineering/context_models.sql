{#- The text of the context models. It comes from the project (the metrics and model descriptions
    dbt has parsed), so it cannot drift from the semantic layer. -#}

{#- One row per metric that semantic-mcp offers: those whose records can be counted
    (data_platform/semantic/catalog.py). -#}
{% macro metric_documents() -%}
    {%- set rows = [] -%}
    {%- for metric in (graph.metrics.values() | sort(attribute='name') if execute else []) -%}
        {%- set params = metric.type_params -%}
        {%- set aggregation = params.metric_aggregation_params -%}
        {%- if metric.config.meta.get('count_metric') or (aggregation and aggregation.agg == 'count') -%}
            {%- if metric.type == 'ratio' -%}
                {%- set how = 'It is ' ~ params.numerator.name ~ ' divided by ' ~ params.denominator.name ~ '.' -%}
            {%- elif metric.type == 'cumulative' -%}
                {%- set how = 'It is the running total of ' ~ params.cumulative_type_params.metric.name ~ '.' -%}
            {%- else -%}
                {%- set how = 'It is the ' ~ aggregation.agg ~ ' of ' ~ params.expr ~ ' in gold.'
                    ~ aggregation.semantic_model ~ ', dated by ' ~ aggregation.agg_time_dimension ~ '.' -%}
            {%- endif -%}
            {%- set text = metric.label ~ ' (' ~ metric.name ~ ') is a governed MetricFlow metric. '
                ~ metric.description ~ ' ' ~ how ~ ' Values come only from query_metric.' -%}
            {%- do rows.append(['metric:' ~ metric.name, 'metric', 'Metric: ' ~ metric.label,
                                metric.name, text]) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(rows) }}
{%- endmacro %}

{#- One row per described gold model. -#}
{% macro model_documents() -%}
    {%- set rows = [] -%}
    {%- for node in (graph.nodes.values() | sort(attribute='name') if execute else []) -%}
        {%- if node.resource_type == 'model' and node.package_name == project_name
               and node.fqn[1] == 'gold' and node.description -%}
            {%- do rows.append(['model:' ~ node.name, 'model', 'Table: gold.' ~ node.name,
                                node.name, node.description | trim]) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(rows) }}
{%- endmacro %}

{#- Rows of embeddings that are missing or stale: what the model embeds and what guard_batch counts. -#}
{% macro embedding_delta() -%}
    {{ return(dbt_context_engineering.incremental_delta_predicate(
        'chunk_id', version=dbt_context_engineering.embedding_fn_fingerprint(),
        version_column='embedding_fn_fingerprint', content_hash_column='content_hash')) }}
{%- endmacro %}
