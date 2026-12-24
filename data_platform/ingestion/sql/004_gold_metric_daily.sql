-- Written by `python -m data_platform.ingestion publish-metrics`, not by dbt.
-- metric_date is the application month/day the value belongs to; metrics without a
-- breakdown use dimension_name = 'all' and dimension_value = 'all'.
CREATE TABLE IF NOT EXISTS gold.metric_daily (
    metric_name text NOT NULL,
    metric_date date NOT NULL,
    dimension_name text NOT NULL,
    dimension_value text NOT NULL,
    metric_value double precision,
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (metric_name, metric_date, dimension_name, dimension_value)
);
