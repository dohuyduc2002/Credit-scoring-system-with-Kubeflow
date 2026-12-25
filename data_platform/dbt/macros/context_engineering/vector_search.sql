{#- Brute force cosine similarity; score 1 is the same direction. -#}
{% macro clickhouse__vector_search(relation, embedding_column, query_embedding, top_k, id_column, select_columns, filter) -%}
select
    {% if id_column is not none %}{{ id_column }},{% endif %}
    {% for column in select_columns or [] %}{{ column }},{% endfor %}
    1 - cosineDistance({{ embedding_column }}, {{ query_embedding }}) as score
from {{ relation }}
{% if filter is not none %}where {{ filter }}{% endif %}
order by score desc{% if id_column is not none %}, {{ id_column }}{% endif %}
limit {{ top_k }}
{%- endmacro %}
