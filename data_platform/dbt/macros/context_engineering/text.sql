{% macro clickhouse__content_hash(text_expression) -%}
    lower(hex(SHA256({{ text_expression }})))
{%- endmacro %}

{% macro clickhouse__collapse_ws(expr) -%}
    replaceRegexpAll(replaceRegexpAll({{ expr }}, '\\s+', ' '), '^ | $', '')
{%- endmacro %}

{% macro clickhouse__contains(haystack, needle) -%}
    position({{ haystack }}, {{ needle }}) > 0
{%- endmacro %}

{#- A backslash escapes inside ClickHouse literals; newlines may stand as they are. -#}
{% macro clickhouse__str_literal(s) -%}
    {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'") }}
{%- endmacro %}
