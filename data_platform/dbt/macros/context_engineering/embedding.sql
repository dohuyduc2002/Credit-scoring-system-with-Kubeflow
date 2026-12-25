{#-
  embed() on ClickHouse. var embedding_model:
  - local-hashing-v2 (default): signed feature hashing into 2048 numbers, in SQL, of words, word pairs
    and, at a lower weight, the 4 and 5 character pieces of each word, so other word forms and spellings
    still match. Free, offline and deterministic, but lexical: it does not know synonyms. Dimension and
    weights come from the retrieval evaluation in tests/data_platform/test_context.py.
  - any other name: ClickHouse aiEmbed, which calls the endpoint in the named collection
    var embedding_credentials and is billed by that provider.
-#}
{% macro clickhouse__embed(input_column, model) -%}
    {%- set model = model or var('embedding_model') -%}
    {%- if model == 'local-hashing-v2' -%}
        {{ local_hashing_embedding(input_column) }}
    {%- else -%}
        aiEmbed({{ input_column }}, {{ dbt_context_engineering.str_literal(model) }},
                map('credentials', {{ dbt_context_engineering.str_literal(var('embedding_credentials')) }}))
    {%- endif -%}
{%- endmacro %}

{#- arrayMap over a one element array names an intermediate value without a column alias, so the
    expression can be used in any query. -#}
{% macro local_hashing_embedding(input_column) -%}
    {%- set stopwords = ('a an and are as at be by can do does for from has have how if in is it its '
        ~ 'may must not of on or should that the their there they this to was what when where which '
        ~ 'who why will with').split() -%}
    {%- set dimensions, gram_weight, gram_sizes = 2048, 0.7, [4, 5] -%}
L2Normalize(arrayMap(
    vector -> if(arrayExists(v -> v != 0, vector), vector,
                 arrayMap(i -> toFloat32(i = 0), range({{ dimensions }}))),
    arrayMap(
        features -> arrayMap(
            totals -> arrayMap(
                i -> toFloat32(totals.2[indexOf(totals.1, i)]),
                range({{ dimensions }})),
            [arrayReduce('sumMap',
                [arrayMap(f -> reinterpretAsUInt32(reverse(substring(SHA256(f.1), 1, 4))) % {{ dimensions }},
                          features)],
                [arrayMap(f -> if(reinterpretAsUInt8(substring(SHA256(f.1), 5, 1)) % 2 = 1, f.2, -f.2),
                          features)])]
        )[1],
        arrayMap(
            words -> arrayConcat(
                arrayMap(w -> (w, 1.0), words),
                arrayMap((a, b) -> (concat(a, ' ', b), 1.0), arrayPopBack(words), arrayPopFront(words))
                {%- for n in gram_sizes %},
                arrayFlatten(arrayMap(
                    w -> arrayMap(i -> (concat('#', substring(concat('^', w, '$'), i, {{ n }})), {{ gram_weight }}),
                                  range(1, length(w) + {{ 4 - n }})),
                    words))
                {%- endfor %}),
            [arrayMap(
                w -> if(length(w) > 3 AND endsWith(w, 's'), substring(w, 1, length(w) - 1), w),
                arrayFilter(
                    w -> NOT has(['{{ stopwords | join("', '") }}'], w),
                    extractAll(lowerUTF8({{ input_column }}), '[a-z0-9]+')))]
        )
    )
)[1])
{%- endmacro %}

{% macro clickhouse__embedding_dimension(vector_expression) -%}
    length({{ vector_expression }})
{%- endmacro %}
