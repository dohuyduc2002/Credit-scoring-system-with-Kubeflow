-- Copy of gold.metric_daily, replaced by `python -m data_platform.ingestion publish-serving`.
-- Metrics without a breakdown use dimension_name = 'all' and dimension_value = 'all'.
CREATE TABLE IF NOT EXISTS serving.metric_daily (
    metric_name text NOT NULL,
    metric_date date NOT NULL,
    dimension_name text NOT NULL,
    dimension_value text NOT NULL,
    metric_value double precision,
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (metric_name, metric_date, dimension_name, dimension_value)
);
