-- Kafka sinks, never dbt. bureau_merged is written by the ClickHouse sink connector (columns
-- are the Avro fields); bureau_features by the feature writer. Query both with FINAL.
CREATE DATABASE IF NOT EXISTS stream;

CREATE TABLE IF NOT EXISTS stream.bureau_merged (
    sk_id_bureau Int64,
    sk_id_curr Nullable(Int64),
    credit_active Nullable(String),
    credit_currency Nullable(String),
    days_credit Nullable(Int64),
    credit_day_overdue Nullable(Int64),
    days_credit_enddate Nullable(Float64),
    days_enddate_fact Nullable(Float64),
    amt_credit_max_overdue Nullable(Float64),
    cnt_credit_prolong Nullable(Int64),
    amt_credit_sum Nullable(Float64),
    amt_credit_sum_debt Nullable(Float64),
    amt_credit_sum_limit Nullable(Float64),
    amt_credit_sum_overdue Nullable(Float64),
    credit_type Nullable(String),
    days_credit_update Nullable(Int64),
    amt_annuity Nullable(Float64),
    months_balance Int64,
    status Nullable(String),
    updated String,
    source_lsn Int64,
    is_deleted UInt8
)
ENGINE = ReplacingMergeTree(source_lsn, is_deleted)
ORDER BY (sk_id_bureau, months_balance);

-- pushed_timestamp is the event time given to the online store: event_timestamp, moved forward
-- where needed so that it rises with every source_lsn of an applicant.
CREATE TABLE IF NOT EXISTS stream.bureau_features (
    sk_id_curr Int64,
    event_timestamp DateTime64(6, 'UTC'),
    source_lsn Int64,
    bureau_loan_count Float64,
    bureau_active_count Float64,
    bureau_credit_sum Float64,
    bureau_debt_sum Float64,
    bureau_overdue_sum Float64,
    bureau_days_credit_max Nullable(Float64),
    pushed_timestamp DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(source_lsn)
ORDER BY sk_id_curr;
