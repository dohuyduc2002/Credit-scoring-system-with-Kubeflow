-- Credit reviews written by ai_platform/agents/review. Score, recommendation and evidence come from tool
-- results read by the service; `report` is the agent's text; the final decision is a person's.
CREATE TABLE IF NOT EXISTS ops.credit_reviews (
    review_id uuid PRIMARY KEY,
    source text NOT NULL CHECK (source IN ('alert', 'api')),
    idempotency_key text NOT NULL,
    sk_id_curr bigint NOT NULL,
    question text NOT NULL,
    requested_by text NOT NULL,
    alert jsonb,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'complete', 'rejected', 'incomplete')),
    status_reasons jsonb NOT NULL DEFAULT '[]',
    attempts integer NOT NULL DEFAULT 1,
    evidence jsonb,
    probability_default double precision CHECK (probability_default BETWEEN 0 AND 1),
    recommendation text CHECK (recommendation IN ('approve', 'decline')),
    report jsonb,
    agent_task_id text,
    prompt_revision text NOT NULL,
    model_revision text NOT NULL,
    final_decision text CHECK (final_decision IN ('approve', 'decline')),
    decided_by text,
    decided_at timestamptz,
    decision_comment text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source, idempotency_key),
    CHECK (num_nulls(final_decision, decided_by, decided_at) IN (0, 3))
);
CREATE INDEX IF NOT EXISTS credit_reviews_applicant_idx ON ops.credit_reviews (sk_id_curr, created_at);
