{{ config(order_by='(document_id, sentence_index)') }}

select
    sentence_id,
    document_id,
    toUInt32(sentence_index) as sentence_index,
    sentence_text
from (
    {{ dbt_context_engineering.split_sentences(ref('documents'), 'document_id', 'text') }}
)
