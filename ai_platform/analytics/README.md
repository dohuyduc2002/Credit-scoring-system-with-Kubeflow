# Analytics agent

A question about the credit portfolio goes through scope, context, hypotheses, a query plan, analysis,
validation, insight and a dashboard proposal. A person decides at `clarify` (only for an ambiguous question), `plan`,
`insight` and `publish`. Models propose; code queries, computes, checks and publishes. The binding
description is in `docs/architecture/PLATFORM_CONTRACT.md`.

The context step asks `search_context` (semantic-mcp) for policy text, metric definitions and model caveats.
The planner reads them and the analyst and insight roles may cite them as `[C01]`; code checks the id, the
numbers and the quotes. Portfolio figures and verdicts still need MetricFlow cells. If the search fails, the run
continues and says so in its limitations.

## Settings

| Variable | Meaning |
|---|---|
| `LLM_BASE_URL`, `GATEWAY_API_KEY` | OpenAI-compatible endpoint (`.../analytics/v1`) and the caller key, also used for MCP |
| `LLM_MODEL`, `LLM_TIMEOUT_SECONDS`, `LLM_MAX_RETRIES` | defaults `analytics`, `240`, `2` |
| `SEMANTIC_MCP_URL` | e.g. `http://agent-gateway.agent-gateway:8080/mcp/semantic` |
| `APP_DB_HOST/PORT/USER/PASSWORD/NAME` | `app-postgres`; apply `schema.sql` first |
| `ANALYTICS_ANALYST_TOKENS` | JSON object, analyst name to token of 16+ characters |
| `ANALYTICS_WORKERS` | runs in parallel per replica, default `2` |
| `METABASE_URL`, `METABASE_PUBLISHER_EMAIL`, `METABASE_PUBLISHER_PASSWORD` | the `analytics-publisher` account |
| `METABASE_PUBLIC_URL` | base of the dashboard link shown to analysts, default `METABASE_URL` |
| `MLFLOW_TRACKING_URI`, `MLFLOW_EXPERIMENT_NAME` | traces go there; no URI, no traces. Experiment default `credit-analytics` |
| `ANALYTICS_TRACE_CONTENT` | `false` leaves prompts, answers, tool data and errors out of traces, default `true` |

Limits are in `policy.yaml`.

## Traces

With `MLFLOW_TRACKING_URI` set, every stretch of a run between two gates is one MLflow trace: stages, prompts
and answers, tool calls and token use, with the analysis id as the session and as the tag `analysis_id`.
The default is to keep the content, because the model sees only aggregated metrics with small groups
suppressed; the analyst's question, comments and name are in it too. Sending happens in the background: a run
never fails or waits for MLflow, and a restart waits at most 5 seconds for the server.

## Run

```bash
uv run --project ai_platform/analytics python -m ai_platform.analytics.api     # the service
uv run --project ai_platform/analytics python -m ai_platform.analytics "Why did the default rate change?"
uv run --project ai_platform/analytics pytest -c tests/analytics/pytest.ini tests/analytics
```

The tests use a scripted model and a stand-in MCP server started with the environment of
`ai_platform/agents`. PostgreSQL must be installed (the newest under `/usr/lib/postgresql`, or set `PG_BIN`).

## Smoke test against a real model

Off by default: no test or deployment runs it, and it spends tokens.

```bash
export LLM_BASE_URL=... GATEWAY_API_KEY=... SEMANTIC_MCP_URL=...
uv run --project ai_platform/analytics python -m ai_platform.analytics.smoke
uv run --project ai_platform/analytics python -m ai_platform.analytics.evals   # the golden cases
```

The smoke run approves the plan and insight gates itself, stops at the publish gate without publishing and
prints calls and tokens per role. `evals --scripted` scores the cases without a model.
