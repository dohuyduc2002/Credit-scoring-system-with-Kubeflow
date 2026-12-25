{#-
  Float addition depends on row order, and ClickHouse aggregates in parallel in no fixed
  order. Summing the sorted values makes a rebuild give the same bits, hence the same
  training snapshot. Like SQL SUM and AVG, both are NULL when every value is NULL.
-#}
{% macro stable_sum(expr) -%}
    if(count({{ expr }}) = 0, null, arraySum(arraySort(groupArray({{ expr }}))))
{%- endmacro %}

{% macro stable_avg(expr) -%}
    {{ stable_sum(expr) }} / nullIf(count({{ expr }}), 0)
{%- endmacro %}
