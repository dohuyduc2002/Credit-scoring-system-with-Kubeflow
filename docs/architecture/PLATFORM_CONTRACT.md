# Platform contract

Names, schemas and interfaces shared between components. Change this file first, then the code.

## Layout

| Path | Contents |
|---|---|
| `data_platform/generation` | deterministic synthetic Home Credit generator |
| `data_platform/ingestion` | landing files → `bronze` loader, training snapshot export |
| `data_platform/dbt` | dbt project (`credit_platform`), tests, snapshots, MetricFlow semantic layer |
| `data_platform/contracts` | YAML data contracts, checked against dbt models |
| `data_platform/streaming` | CDC source, Kafka contracts (Avro), Flink job, feature writer |
| `data_platform/orchestration/airflow` | DAGs |
| `data_platform/metadata/openmetadata` | ingestion workflows |
| `data_platform/bi/metabase` | dashboards as code |
| `ai_platform/features` | Feast repository, online retrieval |
| `ai_platform/ml` | training library, KFP pipeline, tracking, monitoring |
| `ai_platform/serving` | KServe transformer and predictor of the credit model |
| `ai_platform/agents` | MCP tool servers, RAG, prompts |
| `infra/{docker,helm,jenkins,kubernetes,kubeflow,terraform}` | deployment |
| `tests/{data_platform,orchestration,ml,agents,infra}` | tests |

Each Python component has its own `pyproject.toml` and `uv.lock` (Python 3.12). Versions come from `versions.yaml`.

## Databases

Two engines with separate jobs:

| Engine | Service (namespace `data-platform`) | Env | Holds |
|---|---|---|---|
| ClickHouse 26.12, the warehouse and dbt compute | `clickhouse` (HTTP 8123, native 9000) | `CLICKHOUSE_HOST/PORT/USER/PASSWORD` (HTTP port) | databases `bronze`, `silver`, `gold`, `context`, `snapshots` (dbt, batch) and `stream` (Kafka sinks, never dbt) |
| PostgreSQL 18 + pgvector, application state | `app-postgres` (5432), database `credit` | `APP_DB_HOST/PORT/USER/PASSWORD/NAME` | schemas `serving`, `ops`, `rag`, `feast` (registry) |
| PostgreSQL 18, simulated loan system | same server, database `homecredit`, schema `record`, `wal_level=logical` | `SOURCE_DB_*` | CDC source tables |
| Redis | `feast-redis` (6379) | `FEAST_REDIS_URL` | Feast online store |

Secrets: `clickhouse-credentials` (`CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`) and `app-db-credentials`
(`APP_DB_USER`, `APP_DB_PASSWORD`), created per consuming namespace. dbt "schemas" are ClickHouse databases, so names
stay `gold.x`. All identifiers are lower snake case.

- dbt (`dbt-clickhouse`), MetricFlow, Metabase and the snapshot export read and write ClickHouse only.
- `clickhouse-reader-credentials` (`CLICKHOUSE_READER_USER`, `CLICKHOUSE_READER_PASSWORD`): the read-only account of Metabase
  and `semantic-mcp`. Every other client uses `clickhouse-credentials`.
- After dbt and its tests pass, `publish-serving` replaces `serving.metric_daily` in Postgres in one transaction, and
  `feast materialize` loads the loan-history features of `gold.feat_applicant_credit` into Redis. The application and
  bureau features reach Redis through the stream only. The `credit-scorer` transformer and `credit-mcp` read features only
  through the Feast server; `credit-mcp` asks the InferenceService for scores, `insights-mcp` reads Postgres, and none of
  them holds ClickHouse credentials.
- ClickHouse has no multi-statement transactions. Loads are made repeatable by replacing the batch's partition;
  `ops.ingestion_batches` in Postgres is written last, so an interrupted load is simply rerun.
- ClickHouse joins fill unmatched columns with defaults (0, '') unless `join_use_nulls = 1`; it is set for every dbt and
  MetricFlow session. Missing history must be null, never 0.
- Types below are logical: `timestamptz` is `DateTime64(6, 'UTC')`, `text` is `String`, nullable is `Nullable(T)`.

`bronze` tables, Kaggle Home Credit columns lower-cased plus `_batch_id text, _source_file text, _ingested_at timestamptz`:
`applications` (train+test union; `target` null for test; `application_date date`), `bureau`, `bureau_balance`,
`previous_applications`, `pos_cash_balance`, `installments_payments`, `credit_card_balance`.
Kaggle has no absolute dates. If `application_date` is absent, the loader derives it deterministically from `sk_id_curr`;
this is synthetic and must be documented as such.

`gold` tables: `dim_applicant` (SCD2: `valid_from, valid_to, is_current`), `dim_date`, `dim_contract_type`,
`fct_applications` (one row per `sk_id_curr`), `fct_bureau_credits`, `fct_installments`, `obt_application_risk`,
`feat_applicant_credit`, `metric_daily (metric_name, metric_date, dimension_name, dimension_value, metric_value, published_at)`.

`gold.feat_applicant_credit`: key `sk_id_curr bigint`; `event_timestamp timestamptz`, `created_at timestamptz`,
`target int null`, then the model features **in this order**:

- numeric: `amt_income_total, amt_credit, amt_annuity, amt_goods_price, cnt_children, cnt_fam_members,
  region_population_relative, region_rating_client, age_years, employed_years, registration_years, id_publish_years,
  own_car_age, ext_source_1, ext_source_2, ext_source_3, ext_source_mean, credit_income_ratio, annuity_income_ratio,
  credit_goods_ratio, bureau_loan_count, bureau_active_count, bureau_credit_sum, bureau_debt_sum, bureau_overdue_sum,
  bureau_days_credit_max, prev_application_count, prev_refused_count, prev_approved_rate, inst_late_payment_rate,
  inst_payment_ratio_mean, pos_dpd_max, cc_utilization_avg`
- categorical: `name_contract_type, code_gender, flag_own_car, flag_own_realty, name_income_type, name_education_type,
  name_family_status, name_housing_type, occupation_type, organization_type`

Machine-readable form: `data_platform/contracts/gold_feat_applicant_credit.yml`
(`columns: [{name, type, nullable, role: key|timestamp|target|numeric|categorical}]`). ML code reads this file.
Point-in-time rule: history rows dated after the application (`days_* > 0`) never reach a feature.

`bronze.policy_sections (document_id, title, section, text, citation_url)`: the credit policies of
`ai_platform/agents/rag/corpus`, one row per section, replaced as a whole by `load-policies`.

`context` tables (dbt, with [`dbt_context_engineering`](https://docs.getdbt.com/blog/dbt-context-engineering)): `documents`,
`sentences`, `chunks`, `chunk_embeddings`, `knowledge_base`. Sources are the policy sections, the metrics semantic-mcp
offers and the gold model descriptions; the last two come from the dbt graph. **No applicant data may enter `context`:**
an external model reads it. Embedding model: env `EMBEDDING_MODEL`, default `local-hashing-v2` (2048 dimensions: words and character n-grams, lexical);
details in [the data platform guide](../../data_platform/README.md#search-context-for-agents).

`ops` tables (Postgres): `ingestion_batches`, `prediction_log (request_id uuid, sk_id_curr bigint null, model_name, model_version, probability double precision,
decision text, features jsonb, created_at timestamptz)`, `drift_reports (report_id uuid, window_start, window_end,
model_version, feature text, psi double precision, drifted boolean, created_at)`. DDL: `data_platform/ingestion/sql/`.
`rag.corpus_state` and `rag.document_chunks (chunk_id text pk, document_id, title, section, content, content_sha256, corpus_revision,
embedding vector(384), created_at)`: DDL owned by `ai_platform/agents/rag`.

## Batch and streaming

dbt does batch ELT only. Streaming transformations live in Flink only. Both must give the same value for the same history.

```text
batch:   landing parquet -> bronze -> dbt silver/gold (ClickHouse) -> Feast materialize (loan history) -> Redis
stream:  homecredit.record.* -> Debezium -> Kafka -> Flink -> Kafka -> feature-writer -> Redis (Feast push) + stream.*
                                                          \-> credit.risk-alerts -> review worker -> agents
score:   client -> credit-scorer transformer -> Feast server -> Redis
                                            \-> credit-scorer predictor
```

Kafka (Strimzi, namespace `kafka`, bootstrap `credit-kafka-kafka-bootstrap.kafka:9092`), Avro values with the schema registry
(`schema-registry.kafka:8081`), schemas in `data_platform/streaming/schemas`:

| Topic | Key | Producer -> consumer |
|---|---|---|
| `homecredit.record.<table>` (`application`, `bureau`, `bureau_balance`) | primary key | Debezium -> Flink |
| `credit.bureau-merged` | `sk_id_bureau, months_balance` | Flink -> ClickHouse sink connector (`stream.bureau_merged`) |
| `credit.application-features` | `sk_id_curr` | Flink -> feature-writer |
| `credit.bureau-features` | `sk_id_curr` | Flink -> feature-writer |
| `credit.risk-alerts` | `sk_id_curr` | Flink -> credit-review worker |
| `credit.dlq` | source key | records Flink cannot process, with the reason (Avro `dead_letter`), and records the ClickHouse sink rejects, with the reason in the headers |

- `credit.application-features`: `sk_id_curr, event_timestamp, source_lsn` and the thirty application features of the
  contract (the application itself and what is derived from it), bit for bit as dbt computes them. `event_timestamp` is
  when the source row changed, not the application date.
- `credit.bureau-features`: `sk_id_curr, event_timestamp, source_lsn` and the six contract features `bureau_loan_count,
  bureau_active_count, bureau_credit_sum, bureau_debt_sum, bureau_overdue_sum, bureau_days_credit_max`, defined exactly
  as in the dbt model.
- `credit.risk-alerts`: `alert_id (uuid5 of rule + key + source_lsn), sk_id_curr, rule, observed_value, threshold,
  event_timestamp`. Rules: `new_overdue` (overdue sum rises from 0), `severe_delinquency` (monthly status 3, 4 or 5).
- `credit.bureau-merged`: the message key is `sk_id_bureau|months_balance`; `is_deleted` is a boolean, because the sink
  connector refuses an Avro int for a `UInt8` column.
- `source_lsn` strictly increases per applicant in `credit.bureau-features`: `max(lsn, previous + 1)`.
- `stream.application_features.pushed_timestamp` and `stream.bureau_features.pushed_timestamp` are the timestamps the
  feature writer pushed the rows to Feast with.
- Rows read by Debezium's first snapshot raise no alerts: they are history, not changes.
- Debezium's heartbeat topic is `__debezium-heartbeat.homecredit`.
- Delivery is at least once; consumers are idempotent (upsert by key, ignore an older `source_lsn`). Deletes and updates in
  the source are honoured. Offsets are committed only after the store accepted the batch.

Feast (`ai_platform/features`, project `credit`): entity `applicant` (`sk_id_curr`), online store Redis, SQL registry in
Postgres, feature service `credit_underwriting` over three views, each with one producer:

| View | Features | Producer |
|---|---|---|
| `applicant_application` | 30 application features | stream, push source `applicant_application_push` |
| `applicant_bureau_realtime` | the 6 bureau features | stream, push source `applicant_bureau_push` |
| `applicant_history` | 7 features of earlier loans | `materialize` from `gold.feat_applicant_credit` after dbt |

An applicant is known once the application row is online. A view without a row means zero for the contract's non-nullable
columns and null for the others, as in gold (`ai_platform/features/online.py`, used by every reader). Feast silently drops
a push whose timestamp is not newer than the stored one, so a stream `event_timestamp` must strictly increase per key.
Reads go to `feast-server.data-platform:6566` (env `FEAST_SERVER_URL`), which admits the transformer and `credit-mcp`;
pushes go to `feast-push.data-platform:6566`, which admits only the feature writer. Redis credentials: secret
`feast-redis-credentials`. Training still uses the immutable snapshot of `gold`.

## Object storage (any S3 API; SeaweedFS in-cluster, GCS interop in the cloud)

Env: `S3_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, LAKE_BUCKET=credit-lake`.
`landing/<batch_id>/<table>.parquet` + `manifest.json`; `snapshots/training/<snapshot_id>/{train,validation,test,score}.parquet`
+ `manifest.json` (`snapshot_id, created_at, contract_sha256, files:{name:{rows,sha256}}, cutoffs`). Splits are chronological
by `event_timestamp`: 70/15/15. Local paths work too (`file://` or a plain path) so tests need no S3.

## ML and serving

- MLflow registered model `credit-underwriting`, aliases `champion` / `challenger` (stages are gone). The logged artifact is
  **one** sklearn Pipeline: binning → selector → classifier, taking raw feature columns. No separate transformer joblibs.
- KFP pipeline `credit-underwriting-training`: validate_snapshot → train baseline/logreg/xgb/lgbm in parallel → select on
  validation ROC-AUC → evaluate winner once on test → register as `challenger`. Promotion to `champion` is a gated CI step.
- KServe `InferenceService` `credit-scorer`, namespace `credit-serving`: a transformer in front of the predictor. It is
  the only scoring interface: `credit-scorer.credit-serving.svc.cluster.local` inside the cluster (through Knative's local
  gateway), `credit-scorer.ducdh.com` outside (private networks, `:predict` only).
- `POST /v1/models/credit-scorer:predict` with `{"instances": [{"sk_id_curr": 100001}]}` (1 to 100) returns
  `{"predictions": [{request_id, sk_id_curr, probability_default, decision: "approve"|"decline", model_name,
  model_version}]}`. Feature values from the caller are not accepted. 400: a malformed request or an applicant whose
  application has not reached the feature store (the whole request fails). 503: the feature store or the predictor is
  unavailable. 500: any other failure.
- The transformer logs each prediction with its features to `ops.prediction_log` after answering; a failure there never
  fails a prediction. Prometheus metrics on its port 8080: `credit_scorer_requests_total{status}`,
  `credit_scorer_request_seconds`, `credit_scorer_predictions_total{decision}`,
  `credit_scorer_prediction_log_failures_total`.
- Predictor (internal): V2 protocol, one tensor per feature column; outputs `probability_default` (FP64) and `decision`
  (INT64, 1 = decline). The model version is also in the response `parameters`, because KServe's client drops
  `model_version`.
- Tracing: OTLP to `OTEL_EXPORTER_OTLP_ENDPOINT` (`http://otel-collector.monitoring:4317`), W3C trace context. Services
  `credit-scorer-transformer` (spans `predict`, `feature_fetch`, `predictor.infer`) and `credit-scorer`
  (`model.predict`). No applicant data in spans. The collector also sends the AI spans to MLflow (experiment
  `ai-traces`); the analytics agent records its own in `credit-analytics`.

## Agent platform (kagent 1.1, `api.kagent.dev/v1alpha3`, namespace `credit-agents`)

- **LLM:** KServe-hosted vLLM `credit-llm` (Qwen/Qwen3-0.6B) and, optionally, one external API. Reached only through the
  gateways, see "Model routing".
- **Gateway:** `agentgateway` (namespace `agent-gateway`) is the single path for LLM and MCP traffic: caller
  authentication, per-agent tool allow-lists, token and request limits, timeouts, retries, traces. NetworkPolicies block
  every direct path to the model and to the MCP servers.
- **MCP servers:** `credit-mcp` (`feature_lookup`, `credit_scoring`, `knowledge_search`, `chunk_lookup`) and `insights-mcp`
  (`drift_detection`, `metric_lookup`), port 8080, `POST /mcp`. Tools are read-only.
- **Agents:** `credit-coordinator` with `AsTool` subagents `risk-analyst`, `policy-specialist`, `monitoring-specialist`, run
  sandboxed on the Substrate worker pool.
- **Use:** two entry points share one client, `ai_platform/agents/review`. `credit-review-api` (`POST /v1/reviews`,
  `GET /v1/reviews/{id}`, `POST /v1/reviews/{id}/decision`) serves analysts; `credit-review-worker` consumes
  `credit.risk-alerts`. Both store `ops.credit_reviews`
  (status `pending`, `complete`, `rejected` or `incomplete`; the final decision is always a person's).
- **Guarantees:** the score, features and citations in a stored review are copied by code from tool results, never from LLM
  text; a report that disagrees with its evidence is rejected. An agent only recommends: a person records the decision.
  A review started by a risk alert waits until the online features show the change (an overdue sum above zero for
  `new_overdue`, the bureau credit for `severe_delinquency`); if they never do, it is stored as `incomplete`.
- **Evaluation:** `ai_platform/agents/evals` holds golden cases (grounding, tool choice, refusal, prompt injection) and runs in CI
  against recorded or live models.

## Model routing (Bifrost 2.9, namespace `llm-gateway`)

Two gateways, two jobs. `agentgateway` decides **who** may call: caller identity, tool allow-lists, limits. `Bifrost` decides
**which model** answers: the self-hosted one or the external API. Agents only know agentgateway; only agentgateway may call
Bifrost; only Bifrost may call a model.

| Traffic class | agentgateway route | Bifrost virtual key | Model name | Goes to |
|---|---|---|---|---|
| credit reviews (applicant data) | `/v1/chat/completions` | `credit-review` | `credit-llm` | self-hosted only, **never** an external API, also when the model is down |
| analytics (aggregates only) | `/analytics/v1/chat/completions` | `analytics` | `analytics` | external API; self-hosted when that fails or has no key |

The virtual key is added by agentgateway per route, so a caller cannot choose its class. Requests with Bifrost's own
headers (`x-bf-*`, `x-api-key`, `x-goog-api-key`) are refused. Only the self-hosted provider may have a private address. Bifrost reads one `config.json`
(`source_of_truth: config.json`) with every secret as an `env.` reference; its SQLite store is rebuilt at each start. Request
and response content is not logged. The external provider is OpenAI-compatible: its URL and model name are in the
configuration, its key in Secret `llm-external` (`EXTERNAL_LLM_API_KEY`, optional).

## Analytics agent (LangChain and LangGraph, `ai_platform/analytics`)

Answers a business question about the portfolio with governed metrics and, if an analyst approves, publishes a Metabase
dashboard. Only the LangChain stack: `langchain`, `langgraph`, `langchain-openai`, `langchain-mcp-adapters`,
`langgraph-checkpoint-postgres`. kagent is not involved.

```text
question -> scope (-> [clarify] -> scope) -> context -> hypothesize -> plan -> [plan] -> analyse (parallel steps) -> validate
         -> insight -> [insight] -> propose dashboard -> [publish] -> publish            [x] = a person decides; the run waits in Postgres
```

- **Roles.** `scope`, `hypothesis`, `planner`, `analyst`, `insight` and `viz` are model calls with their own prompt and a typed
  output. Orchestration, queries, arithmetic, validation and publishing are code.
- **Skills.** `ai_platform/analytics/skills/<name>/SKILL.md`. The prompt lists names and descriptions; the text of a strategy
  is loaded only when it is chosen. Strategies: `trend-driver`, `segment-profile`, `root-cause`, `concentration`. A strategy
  whose required data is missing is `blocked`, never approximated.
- **Context.** `context` is code, not a model call. It asks `search_context` once, with the question and any clarification
  answers, for `context_passages` (5, in `policy.yaml`) passages of policy text, metric definitions and table caveats, and
  numbers them `C01`, `C02`, ... The planner, analyst and insight roles read them. A failed search does not stop the run: it
  continues without passages and the insight lists that as a limitation.
- **Numbers.** Portfolio figures come only from `query_metric`. A plan with an unknown metric, dimension or filter is refused by
  code. Every number in an insight cites a result cell or a passage that contains it, and code compares the two.
- **Passage citations** (`[C01]`) may explain or define. Code checks that the passage was retrieved, that a number cited only
  to it is in its text and that quoted words are verbatim there. A passage never shows what the portfolio did: verdicts and
  portfolio figures and movements still need metric cells, and so does any finding on a hypothesis.
- **Validation** uses another query than the analysis (for example the total without grouping). A critical finding sends the
  step back, at most twice; other findings must appear as limitations. A hypothesis is `support`, `refute` or
  `inconclusive`; groups under `min_group_size` cannot support one, and nothing is called a cause.
- **Gates.** `clarify` (only when the question is ambiguous, at most 2 rounds), `plan`, `insight`, `publish`. The analyst's name comes from their token and the time from the clock. The decision
  names the digest of what was shown; if it changed since, it is refused. The model has no tool that writes. If publishing
  fails, the run goes back to the `publish` gate with `last_error`; nothing is published without a new approval.
- **API** `analytics-api` (port 8080): `POST /v1/analyses` `{request_id, question}` → 202; `GET /v1/analyses/{id}`;
  `POST /v1/analyses/{id}/decisions` `{gate, decision: approve|edit|reject, ref, comment}`. The result has
  `passages: [{id, title, source_type, citation_url}]`, the retrieved passages that the run's texts cite; the content of the
  `plan`, `insight` and `publish` gates has the same field when something is cited. `edit`, and the
  answer to `clarify`, need a comment (422 without). A repeated decision changes nothing; a stale `ref`, or a `request_id` used
  for another question, is 409. A run whose worker fails 3 times ends as `stopped`. State: LangGraph checkpoints in schema
  `analytics` of `app-postgres`, database `credit`; index table `ops.analyses`, decisions `ops.analysis_decisions`.

**`semantic-mcp`** (namespace `data-platform`, port 8080, `POST /mcp`, image `credit-data-platform`, code
`data_platform/semantic`), read-only, behind agentgateway at `/mcp/semantic`, only for caller `analytics-agent`:

| Tool | Input | Output |
|---|---|---|
| `list_metrics` | none | `metrics: [{name, label, description, type, additive, count_metric, dimensions: [{name, kind: time or categorical, grains}]}]`, `data_from`, `data_to` |
| `query_metric` | `metrics` (1 to 5), `group_by` (0 to 3, e.g. `metric_time__month`, `application__name_income_type`), `filters: [{dimension, op: in or not_in, values}]`, `start_date`, `end_date`, `limit` (at most 1000) | `columns`, `rows`, `row_count`, `sql`, `ran_at`, `suppressed_groups` |
| `metric_lineage` | `metric` | `model`, `upstream`, `owner`, `description` |
| `search_context` | `question` (3 to 500 characters), `source_types` (of `policy`, `metric`, `model`; default all), `limit` (1 to 8, default 5) | `embedding_model`, `passages: [{id, source_type, title, text, citation_url (or null), score}]`, best first |

`search_context` returns text only, never data. Passages scoring under the threshold are dropped; `passages` is empty when
nothing fits. The question reaches ClickHouse as a query parameter of SQL that dbt compiled when the server started.

`query_metric` takes names and values, never SQL. Too many rows is the error `limit_exceeded`, never a silent cut. Groups with
fewer than 5 records are suppressed and counted. `code_gender` is not offered. Results hold aggregates only, so they may go to
the external model. Suppression covers one answer: comparing several queries can still isolate a few records.

Each metric names in `count_metric` how many records stand behind it, which is what suppression uses: `default_rate` →
`labelled_application_count`, `avg_credit_income_ratio` → `credit_income_ratio_count`, `late_payment_rate` →
`installment_count`, cumulative metrics → `cumulative_application_count`, the others → `application_count`. A metric without one
is not offered. A cumulative metric takes `start_date` only when grouped by time.

**Publishing** uses the Metabase account `analytics-publisher`, which can only write to collection `Analyses`. Metabase and
`semantic-mcp` read the warehouse as the ClickHouse account `credit_reader`, which may only `SELECT` from `gold`, `context` and `stream.bureau_merged`. The dashboard's
name carries the analysis id, so publishing twice updates one dashboard.

## Airflow DAG ids

`dp1_landing_to_bronze` → `dp2_bronze_to_gold` (load-policies + Cosmos dbt + MetricFlow + publish-serving + Feast materialize) → `dp3_training_snapshot`;
`openmetadata_ingestion`, `model_monitoring` (drift → conditional KFP retrain), `rag_policy_ingestion`.

## Namespaces and exposure

`data-platform` (Airflow, ClickHouse, Postgres `app-postgres`, Redis, Metabase, SeaweedFS), `kafka`, `flink`, `keda`, `agent-gateway`, `openmetadata`, `mlflow`, `credit-serving`,
`credit-agents`, `llm-gateway`, `kagent`, `monitoring`, `kubeflow`. External traffic uses the Gateway API on Istio
(`Gateway` `platform-gateway` in `platform-ingress`, one `HTTPRoute` per public service; Kafka UI has no login and no route); ingress-nginx is retired.
Hosts keep the `*.ducdh.com` pattern. No credentials in git: manifests reference Secrets by name.
Every workload runs non-root with requests, limits and probes.
