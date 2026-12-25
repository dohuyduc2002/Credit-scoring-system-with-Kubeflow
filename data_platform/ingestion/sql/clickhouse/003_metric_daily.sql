-- Written by `python -m data_platform.ingestion publish-metrics`, not by dbt.
-- metric_date is the day the value belongs to; metrics without a breakdown use
-- dimension_name = 'all' and dimension_value = 'all'.
CREATE TABLE IF NOT EXISTS gold.metric_daily (
    metric_name String,
    metric_date Date32,
    dimension_name String,
    dimension_value String,
    metric_value Nullable(Float64),
    published_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC')
)
ENGINE = MergeTree
ORDER BY (metric_name, dimension_name, dimension_value, metric_date);
