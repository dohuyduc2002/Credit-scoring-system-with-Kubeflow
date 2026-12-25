# kagent 1.1.1 and Agent Substrate 1.1.0

Commands follow `helm/README.md` of kagent v1.1.1 and the chart READMEs of
[kagent-dev/substrate v1.1.0](https://github.com/kagent-dev/substrate/tree/v1.1.0/charts). Run them from the
repository root, or use `infra/install.sh agents`, which does all of this in order. `kagent-crds` and `substrate-crds` take no values.

## Prerequisites

- Kubernetes with the `ClusterTrustBundle`, `ClusterTrustBundleProjection` and `PodCertificateRequest`
  feature gates and the `certificates.k8s.io/v1beta1` API.
- Worker nodes with cgroup v2. On cgroup v1 the agent sandbox's worker pods restart in a loop, and agents
  never become ready.
- Namespaces from `infra/kubernetes/namespaces`, the platform PostgreSQL, S3 store (bucket `ate-snapshots`),
  OpenTelemetry collector and the `credit-llm` InferenceService.
- A checkout of substrate v1.1.0 for its CA tooling.

## 1. Substrate certificate authorities and CRDs

```bash
helm upgrade --install substrate-crds oci://ghcr.io/kagent-dev/substrate/helm/substrate-crds --version 1.1.0 \
  --namespace ate-system --create-namespace

# inside the substrate checkout
go run ./cmd/ate-setup create podcertificate-controller-cas
go run ./cmd/ate-setup create jwt-authority-pool
go run ./cmd/ate-setup create actor-id-ca-pool
go run ./cmd/ate-setup create actor-id-ca-certs
go run ./cmd/ate-setup create egress-mitm-ca-pool
go run ./cmd/ate-setup create api-authentication-config   # trusts this cluster's service account issuer

helm upgrade --install substrate-podcert oci://ghcr.io/kagent-dev/substrate/helm/substrate-podcert \
  --version 1.1.0 --namespace podcertificate-controller-system --create-namespace --wait --timeout=5m
```

## 2. Databases and Secrets

Run `go/core/pkg/postgressetup/setup.sql` (kagent) and `pkg/postgressetup/setup.sql` (substrate) with `psql`
as a database administrator, with the variables listed in the kagent chart README and the `substrate_*`
equivalents. Pass passwords through environment variables. Then create the Secrets below
(`infra/install.sh secrets` generates the `ate-snapshot-s3` and `credit-agents` ones):

| Namespace | Secret | Keys |
| --- | --- | --- |
| `kagent` | `kagent-postgres-owner` | `ownerConnectionString` |
| `kagent` | `kagent-postgres-readwrite` | `readWriteConnectionString` |
| `ate-system` | `substrate-postgres-owner` | `ownerConnectionString` |
| `ate-system` | `substrate-postgres-readwrite` | `readWriteConnectionString` |
| `ate-system` | `ate-snapshot-s3` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` |
| `credit-agents` | `credit-mcp-auth`, `insights-mcp-auth` | `token` (random, 16+ characters) |
| `agent-gateway` | `agent-gateway-secrets` | `SESSION_KEY` (64 hex), `CREDIT_MCP_TOKEN`, `INSIGHTS_MCP_TOKEN`, `SEMANTIC_MCP_TOKEN` (the MCP tokens), `AGW_KEY_{COORDINATOR,RISK_ANALYST,POLICY_SPECIALIST,MONITORING_SPECIALIST,REVIEW_SERVICE,ANALYTICS_AGENT}`, `BIFROST_KEY_{REVIEW,ANALYTICS}` (the virtual keys below) |
| `llm-gateway` | `bifrost-secrets` | `BIFROST_KEY_{REVIEW,ANALYTICS}` (`sk-bf-` and 16+ random characters), `BIFROST_ADMIN_USERNAME`, `BIFROST_ADMIN_PASSWORD`, `BIFROST_ENCRYPTION_KEY` |
| `llm-gateway` | `llm-external` (optional) | `EXTERNAL_LLM_API_KEY` |
| `data-platform` | `semantic-mcp-auth` | `token` (`SEMANTIC_MCP_TOKEN`) |
| `data-platform`, `credit-agents` | `metabase-publisher` | `METABASE_PUBLISHER_EMAIL`, `METABASE_PUBLISHER_PASSWORD` |
| `credit-agents` | `gateway-key-analytics-agent` | `apiKey` (`AGW_KEY_ANALYTICS_AGENT`) |
| `credit-agents` | `credit-analytics-auth` | `ANALYTICS_ANALYST_TOKENS` (JSON, analyst name to token) |
| `credit-agents` | `credit-analytics-app-db` | `APP_DB_USER`, `APP_DB_PASSWORD` |
| `credit-agents` | `gateway-key-coordinator`, `gateway-key-review-service` | `apiKey` (the matching `AGW_KEY_*`) |
| `credit-agents` | `gateway-key-risk-analyst`, `gateway-key-policy-specialist`, `gateway-key-monitoring-specialist` | `authorization` (`Bearer <AGW_KEY_*>`) |
| `credit-agents` | `credit-review-auth` | `REVIEW_ANALYST_TOKENS` (JSON, analyst name to token) |
| `credit-agents` | `credit-review-app-db` | `APP_DB_USER`, `APP_DB_PASSWORD` |
| `credit-agents` | `credit-agents-app-db` | `APP_DB_USER`, `APP_DB_PASSWORD` |

## 3. Substrate, then kagent

```bash
helm upgrade --install substrate-atelet oci://ghcr.io/kagent-dev/substrate/helm/substrate-atelet \
  --version 1.1.0 --namespace ate-system -f infra/helm/kagent/atelet-values.yaml --wait
helm upgrade --install substrate oci://ghcr.io/kagent-dev/substrate/helm/substrate \
  --version 1.1.0 --namespace ate-system -f infra/helm/kagent/substrate-values.yaml --wait

kubectl label namespace kagent ate.dev/api-access=true --overwrite
helm upgrade --install kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds --version 1.1.1 \
  --namespace kagent
helm upgrade --install kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent --version 1.1.1 \
  --namespace kagent -f infra/helm/kagent/kagent-values.yaml --wait
```

Install the released `kagent` chart, not the source tree: the release adds the digests of the runtime images.

## 4. Policy corpus and agents

```bash
# As the database owner: APP_DB_* plus EMBEDDINGS_BACKEND as in the agents ConfigMap.
python -m ai_platform.agents.rag ingest
# Least privilege for the MCP servers (needs the ingestion and RAG tables).
psql "$APP_DB_ADMIN_URL" -v ON_ERROR_STOP=1 -f ai_platform/agents/rag/reader_role.sql \
  -c 'grant credit_agents_reader to credit_agents'
# Role of the review API and worker (needs data_platform/ingestion/sql/app_db/004_credit_reviews.sql).
psql "$APP_DB_ADMIN_URL" -v ON_ERROR_STOP=1 -f ai_platform/agents/review/writer_role.sql \
  -c 'grant credit_agents_reviewer to <review login>'
# Schema and role of the analytics agent.
psql "$APP_DB_ADMIN_URL" -v ON_ERROR_STOP=1 -f ai_platform/analytics/schema.sql \
  -c 'grant credit_analytics to <analytics login>'
# Needs KEDA. The gateways come first: the agents reach the model and tools only through them. Before using an
# external model, set its address and name in llm-gateway/config.json; without `llm-external` none is called.
kubectl apply -k infra/kubernetes/llm-gateway
kubectl apply -k infra/kubernetes/agent-gateway
kubectl apply -k infra/kubernetes/agents
kubectl apply -k infra/kubernetes/agents/worker-pool
kubectl apply -k infra/kubernetes/agent-gateway/dashboard
kubectl get agents.api.kagent.dev -n credit-agents
```

The kagent API and UI run with the chart's default `insecure` authentication: keep them cluster-internal
until an OIDC proxy is configured.
