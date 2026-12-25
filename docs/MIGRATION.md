# Moving from the 2025 version

The 2025 version is branch `v2.0`; nothing in its history was changed. Its screenshots are still in [`media/`](../media).

| 2025 (`v2.0`) | Now | Why |
|---|---|---|
| BigQuery / Cloud SQL warehouse | ClickHouse, transformed by dbt | one engine for dbt, MetricFlow, Metabase and the stream tables |
| Kafka Connect sinks to GCS and BigQuery, seven topics | ClickHouse sink; three captured tables (`application`, `bureau`, `bureau_balance`) | the stream now serves the bureau features; the other tables arrive in batches |
| Feast repository and server in `feast/`, `helm-charts/feast` | `ai_platform/features`, `infra/kubernetes/feast` | generated from the gold contract; separate read and push servers |
| Avro schemas in `src/stream_processing` | `data_platform/streaming/schemas` | next to the job that uses them |
| Model served inside the API | KServe model server behind the Credit API | independent releases and canaries |
| MLflow stages | aliases `champion` and `challenger` | stages were removed from MLflow |
| MinIO | SeaweedFS | the MinIO repository is archived |
| ingress-nginx | Istio with the Gateway API | ingress-nginx is retired |
| Streamlit UI, Evidently service | Metabase dashboard, drift DAG writing `ops.drift_reports` | no separate services to run |
| Slack message sent by the training pipeline | Alertmanager alerts to Slack only | not carried over; training results are in MLflow and Airflow |
| Old API routes | `/v1/predictions`, `/v1/predictions/by-id`, `/v1/features/{id}` | versioned contract; clients must be updated |
| `terraform/{gcp,aks,azure}` | `infra/terraform/{gke,aks,azure_vm}` | no public buckets, no database password in code |

## Before you deploy

1. **Change the old database password.** `terraform/gcp/database.tf` on `v2.0` contains it in plain text, and it stays in the
   git history. If anything still uses it, replace it there.
2. The Terraform state layout is new. Do not apply these modules to the old state.
3. Data is not migrated: load the files again (`data_platform/README.md`) and retrain.
