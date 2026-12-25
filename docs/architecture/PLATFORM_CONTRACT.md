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
| `ai_platform/serving` | KServe predictor |
| `ai_platform/inference` | Credit API (FastAPI) |
| `ai_platform/agents` | MCP tool servers, RAG, prompts |
| `infra/{docker,helm,jenkins,kubernetes,kubeflow,terraform}` | deployment |
| `tests/{data_platform,orchestration,ml,agents,infra}` | tests |

Each Python component has its own `pyproject.toml` and `uv.lock` (Python 3.12). Versions come from `versions.yaml`.

## Databases

Two engines with separate jobs:

| Engine | Service (namespace `data-platform`) | Env | Holds |
|---|---|---|---|
| ClickHouse 26.12, the warehouse and dbt compute | `clickhouse` (HTTP 8123, native 9000) | `CLICKHOUSE_HOST/PORT/USER/PASSWORD` (HTTP port) | databases `bronze`, `silver`, `gold`, `snapshots` (dbt, batch) and `stream` (Kafka sinks, never dbt) |
| PostgreSQL 18 + pgvector, application state | `app-postgres` (5432), database `credit` | `APP_DB_HOST/PORT/USER/PASSWORD/NAME` | schemas `serving`, `ops`, `rag`, `feast` (registry) |
| PostgreSQL 18, simulated loan system | same server, database `homecredit`, schema `record`, `wal_level=logical` | `SOURCE_DB_*` | CDC source tables |
| Redis | `feast-redis` (6379) | `FEAST_REDIS_URL` | Feast online store |

Secrets: `clickhouse-credentials` (`CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`) and `app-db-credentials`
(`APP_DB_USER`, `APP_DB_PASSWORD`), created per consuming namespace. dbt "schemas" are ClickHouse databases, so names
stay `gold.x`. All identifiers are lower snake case.

- dbt (`dbt-clickhouse`), MetricFlow, Metabase and the snapshot export read and write ClickHouse only.
- After dbt and its tests pass, `publish-serving` replaces `serving.metric_daily` in Postgres in one transaction, and
  `feast materialize` loads `gold.feat_applicant_credit` into Redis. The Credit API reads features only through Feast;
  the MCP servers read Postgres and the Credit API. Neither holds ClickHouse credentials.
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

`ops` tables (Postgres): `ingestion_batches`, `prediction_log (request_id uuid, sk_id_curr bigint null, model_name, model_version, probability double precision,
decision text, features jsonb, created_at timestamptz)`, `drift_reports (report_id uuid, window_start, window_end,
model_version, feature text, psi double precision, drifted boolean, created_at)`. DDL: `data_platform/ingestion/sql/`.
`rag.corpus_state` and `rag.document_chunks (chunk_id text pk, document_id, title, section, content, content_sha256, corpus_revision,
embedding vector(384), created_at)`: DDL owned by `ai_platform/agents/rag`.

## Batch and streaming

dbt does batch ELT only. Streaming transformations live in Flink only. Both must give the same value for the same history.

```text
batch:   landing parquet -> bronze -> dbt silver/gold (ClickHouse) -> Feast materialize -> Redis
stream:  homecredit.record.* -> Debezium -> Kafka -> Flink -> Kafka -> feature-writer -> Redis (Feast push) + stream.*
                                                          \-> credit.risk-alerts -> review worker -> agents
```

Kafka (Strimzi, namespace `kafka`, bootstrap `credit-kafka-kafka-bootstrap.kafka:9092`), Avro values with the schema registry
(`schema-registry.kafka:8081`), schemas in `data_platform/streaming/schemas`:

| Topic | Key | Producer -> consumer |
|---|---|---|
| `homecredit.record.<table>` (`application`, `bureau`, `bureau_balance`) | primary key | Debezium -> Flink |
| `credit.bureau-merged` | `sk_id_bureau, months_balance` | Flink -> ClickHouse sink connector (`stream.bureau_merged`) |
| `credit.bureau-features` | `sk_id_curr` | Flink -> feature-writer |
| `credit.risk-alerts` | `sk_id_curr` | Flink -> credit-review worker |
| `credit.dlq` | source key | records Flink cannot process, with the reason (Avro `dead_letter`), and records the ClickHouse sink rejects, with the reason in the headers |

- `credit.bureau-features`: `sk_id_curr, event_timestamp, source_lsn` and the six contract features `bureau_loan_count,
  bureau_active_count, bureau_credit_sum, bureau_debt_sum, bureau_overdue_sum, bureau_days_credit_max`, defined exactly
  as in the dbt model.
- `credit.risk-alerts`: `alert_id (uuid5 of rule + key + source_lsn), sk_id_curr, rule, observed_value, threshold,
  event_timestamp`. Rules: `new_overdue` (overdue sum rises from 0), `severe_delinquency` (monthly status 3, 4 or 5).
- `credit.bureau-merged`: the message key is `sk_id_bureau|months_balance`; `is_deleted` is a boolean, because the sink
  connector refuses an Avro int for a `UInt8` column.
- `source_lsn` strictly increases per applicant in `credit.bureau-features`: `max(lsn, previous + 1)`.
- `stream.bureau_features.pushed_timestamp` is when the feature writer pushed the row to Feast.
- Rows read by Debezium's first snapshot raise no alerts: they are history, not changes.
- Debezium's heartbeat topic is `__debezium-heartbeat.homecredit`.
- Delivery is at least once; consumers are idempotent (upsert by key, ignore an older `source_lsn`). Deletes and updates in
  the source are honoured. Offsets are committed only after the store accepted the batch.

Feast (`ai_platform/features`, project `credit`): entity `applicant` (`sk_id_curr`); batch view `applicant_credit` from
`gold.feat_applicant_credit` (ClickHouse offline store); stream view `applicant_bureau_realtime` fed by a push source; online
store Redis; SQL registry in Postgres. For the six bureau features the API uses the stream value when it is newer than the
batch row, and `GET /v1/features` reports which one in `bureau_source` (`batch` or `stream`). Feast silently drops a push
whose timestamp is not newer than the stored one, so stream `event_timestamp` must strictly increase per key. Reads go to
`feast-server.data-platform:6566` (API env `FEAST_SERVER_URL`), pushes to `feast-push.data-platform:6566`, which admits only
the feature writer. Redis credentials: secret `feast-redis-credentials`. Training still uses the immutable snapshot of `gold`.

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
- KServe `InferenceService` `credit-scorer`, namespace `credit-serving`, V2 protocol, one V2 tensor per feature column;
  outputs `probability_default` (FP64) and `decision` (INT64, 1 = decline).
- Credit API: `credit-api.credit-serving:8000`; `POST /v1/predictions` `{instances:[{sk_id_curr?, ...features}]}`,
  `POST /v1/predictions/by-id` `{sk_id_curr}`, `GET /v1/features/{sk_id_curr}`, `GET /healthz`, `GET /readyz`, `GET /metrics`.
  Prediction item: `{request_id, sk_id_curr, probability_default, decision: "approve"|"decline", model_name, model_version}`.
- Tracing: OTLP to `OTEL_EXPORTER_OTLP_ENDPOINT` (`http://otel-collector.monitoring:4317`).

## Agent platform (kagent 1.1, `api.kagent.dev/v1alpha3`, namespace `credit-agents`)

- **LLM:** KServe-hosted vLLM `credit-llm` (Qwen/Qwen3-0.6B), one `ModelConfig`. Reached only through the gateway.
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
- **Evaluation:** `ai_platform/agents/evals` holds golden cases (grounding, tool choice, refusal, prompt injection) and runs in CI
  against recorded or live models.

## Airflow DAG ids

`dp1_landing_to_bronze` → `dp2_bronze_to_gold` (Cosmos dbt + MetricFlow + publish-serving + Feast materialize) → `dp3_training_snapshot`;
`openmetadata_ingestion`, `model_monitoring` (drift → conditional KFP retrain), `rag_policy_ingestion`.

## Namespaces and exposure

`data-platform` (Airflow, ClickHouse, Postgres `app-postgres`, Redis, Metabase, SeaweedFS), `kafka`, `flink`, `keda`, `agent-gateway`, `openmetadata`, `mlflow`, `credit-serving`,
`credit-agents`, `kagent`, `monitoring`, `kubeflow`. External traffic uses the Gateway API on Istio
(`Gateway` `platform-gateway` in `platform-ingress`, one `HTTPRoute` per public service; Kafka UI has no login and no route); ingress-nginx is retired.
Hosts keep the `*.ducdh.com` pattern. No credentials in git: manifests reference Secrets by name.
Every workload runs non-root with requests, limits and probes.
