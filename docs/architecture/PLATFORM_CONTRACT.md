# Platform contract

Names, schemas and interfaces shared between components. Change this file first, then the code.

## Layout

| Path | Contents |
|---|---|
| `data_platform/generation` | deterministic synthetic Home Credit generator |
| `data_platform/ingestion` | landing files → `bronze` loader, training snapshot export |
| `data_platform/dbt` | dbt project (`credit_platform`), tests, snapshots, MetricFlow semantic layer |
| `data_platform/contracts` | YAML data contracts, checked against dbt models |
| `data_platform/orchestration/airflow` | DAGs |
| `data_platform/metadata/openmetadata` | ingestion workflows |
| `data_platform/bi/metabase` | dashboards as code |
| `ai_platform/ml` | training library, KFP pipeline, tracking, monitoring |
| `ai_platform/serving` | KServe predictor |
| `ai_platform/inference` | Credit API (FastAPI) |
| `ai_platform/agents` | MCP tool servers, RAG, prompts |
| `infra/{docker,helm,kubernetes,kubeflow,terraform}` | deployment |
| `tests/{data_platform,orchestration,ml,agents,infra}` | tests |

Each Python component has its own `pyproject.toml` and `uv.lock` (Python 3.12). Versions come from `versions.yaml`.

## Warehouse (PostgreSQL 18, database `credit`)

Env: `WAREHOUSE_HOST/PORT/USER/PASSWORD/DB`. All identifiers are lower snake case. Schemas: `bronze`, `silver`, `gold`,
`ops`, `rag`.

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

`ops` tables: `prediction_log (request_id uuid, sk_id_curr bigint null, model_name, model_version, probability double precision,
decision text, features jsonb, created_at timestamptz)`, `drift_reports (report_id uuid, window_start, window_end,
model_version, feature text, psi double precision, drifted boolean, created_at)`. DDL: `data_platform/ingestion/sql/`.
`rag.document_chunks (chunk_id text pk, document_id, title, section, content, content_sha256, corpus_revision,
embedding vector(384), created_at)`: DDL owned by `ai_platform/agents/rag`.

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

## Agents (kagent 1.1, `api.kagent.dev/v1alpha3`, namespace `credit-agents`)

- LLM: KServe-hosted vLLM `InferenceService` `credit-llm` (Qwen/Qwen3-0.6B, OpenAI-compatible), one `ModelConfig` `credit-llm`.
- `credit-mcp` (port 8080, `POST /mcp`, streamable HTTP): `feature_lookup`, `credit_scoring`, `knowledge_search`, `chunk_lookup`.
- `insights-mcp`: `drift_detection`, `metric_lookup`.
- Agents: `credit-coordinator` with `AsTool` subagents `risk-analyst`, `policy-specialist`, `monitoring-specialist`.
- The score always comes from the model, never from the LLM. Tools are read-only.

## Airflow DAG ids

`dp1_landing_to_bronze` → `dp2_bronze_to_gold` (Cosmos dbt + MetricFlow publish) → `dp3_training_snapshot`;
`openmetadata_ingestion`, `model_monitoring` (drift → conditional KFP retrain), `rag_policy_ingestion`.

## Namespaces and exposure

`data-platform` (Airflow, Postgres `warehouse-postgres`, Metabase, SeaweedFS), `openmetadata`, `mlflow`, `credit-serving`,
`credit-agents`, `kagent`, `monitoring`, `kubeflow`. External traffic uses the Gateway API on Istio
(`Gateway` `platform-gateway` in `platform-ingress`, one `HTTPRoute` per service); ingress-nginx is retired.
Hosts keep the `*.ducdh.com` pattern. No credentials in git: manifests reference Secrets by name.
Every workload runs non-root with requests, limits and probes.
