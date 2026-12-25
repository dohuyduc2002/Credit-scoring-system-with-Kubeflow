{#-
  New bronze rows, one per business key (latest load wins, so exact duplicates and
  re-deliveries collapse). The one day look-back covers batches that committed out of order;
  delete+insert on the same key makes re-processing harmless.
-#}
{% macro new_rows_only() -%}
{% if is_incremental() %}
where _ingested_at >= (select max(_ingested_at) - interval 1 day from {{ this }})
{% endif %}
{%- endmacro %}

{% macro latest_rows(relation, keys) -%}
select *
from {{ relation }}
{{ new_rows_only() }}
order by {{ keys | join(', ') }}, _ingested_at desc, _batch_id desc
limit 1 by {{ keys | join(', ') }}
{%- endmacro %}

{#- Home Credit encodes "not applicable" day offsets as 365243. -#}
{% macro null_if_sentinel(column) -%}
    nullIf(latest.{{ column }}, 365243) as {{ column }}
{%- endmacro %}
