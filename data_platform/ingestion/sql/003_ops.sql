CREATE TABLE IF NOT EXISTS ops.ingestion_batches (
    batch_id text PRIMARY KEY,
    source text NOT NULL,
    manifest_sha256 text NOT NULL,
    row_counts jsonb NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.prediction_log (
    request_id uuid NOT NULL,
    sk_id_curr bigint,
    model_name text NOT NULL,
    model_version text NOT NULL,
    probability double precision NOT NULL CHECK (probability BETWEEN 0 AND 1),
    decision text NOT NULL CHECK (decision IN ('approve', 'decline')),
    features jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS prediction_log_created_at_idx ON ops.prediction_log (created_at);
CREATE INDEX IF NOT EXISTS prediction_log_request_id_idx ON ops.prediction_log (request_id);

CREATE TABLE IF NOT EXISTS ops.drift_reports (
    report_id uuid NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    model_version text NOT NULL,
    feature text NOT NULL,
    psi double precision NOT NULL,
    drifted boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (report_id, feature)
);
CREATE INDEX IF NOT EXISTS drift_reports_created_at_idx ON ops.drift_reports (created_at);
