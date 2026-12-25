{#- ClickHouse implementations of the dbt_context_engineering helpers that the context models use. -#}

{#- Ordered aggregation: sort (order, value) tuples; a tuple also keeps NULL values. -#}
{% macro clickhouse__array_agg(expr, order_expr) -%}
    arrayMap(x -> x.2, arraySort(x -> x.1, groupArray(({{ order_expr }}, {{ expr }}))))
{%- endmacro %}

{% macro clickhouse__string_agg(expr, sep, order_expr) -%}
    arrayStringConcat({{ clickhouse__array_agg(expr, order_expr) }}, '{{ sep }}')
{%- endmacro %}

{#- Unlike the package default, a sentence ends only at [.!?]+ followed by white space or the
    end of the text, so "3.5" and "credit.risk-alerts" stay whole. -#}
{% macro clickhouse__split_sentences_core(relation, id_column, text_column) -%}
    select
        document_id,
        sentence_index,
        replaceRegexpAll(part, '^\\s+|\\s+$', '') as sentence_text
    from (
        select
            {{ id_column }} as document_id,
            splitByChar('\x01', replaceRegexpAll({{ text_column }}, '([.!?]+)(\\s+|$)', '\\1\x01')) as parts
        from {{ relation }}
    )
    array join parts as part, arrayEnumerate(parts) as sentence_index
{%- endmacro %}
