-- One row per section of the credit policies, replaced as a whole by `load-policies`.
CREATE TABLE IF NOT EXISTS bronze.policy_sections (
    document_id String,
    title String,
    section String,
    text String,
    citation_url String
) ENGINE = MergeTree ORDER BY document_id;
