# kagent 1.1.1 and Agent Substrate 1.1.0

Commands follow `helm/README.md` of kagent v1.1.1 and the chart READMEs of
[kagent-dev/substrate v1.1.0](https://github.com/kagent-dev/substrate/tree/v1.1.0/charts). Run them from the
repository root. `kagent-crds` and `substrate-crds` take no values.

## Prerequisites

- Kubernetes with the `ClusterTrustBundle`, `ClusterTrustBundleProjection` and `PodCertificateRequest`
  feature gates and the `certificates.k8s.io/v1beta1` API.
- Namespaces from `infra/kubernetes/namespaces`, the platform PostgreSQL, S3 store (bucket `ate-snapshots`),
  OpenTelemetry collector and the `credit-llm` InferenceService.
- A checkout of substrate v1.1.0 for its CA tooling.

## 1. Substrate certificate authorities and CRDs

```bash
helm upgrade --install substrate-crds oci://ghcr.io/kagent-dev/substrate/helm/substrate-crds --version 1.1.0 \
  --namespace ate-system --create-namespace

# inside the substrate checkout
go run ./cmd/ate-setup create podcertificate-controller-cas
go run ./cmd/ate-setup create actor-id-ca-pool
go run ./cmd/ate-setup create actor-id-ca-certs
go run ./cmd/ate-setup create egress-mitm-ca-pool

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
| `credit-agents` | `credit-mcp-auth`, `insights-mcp-auth` | `token` (random, 16+ characters), `authorization` (`Bearer <token>`) |
| `credit-agents` | `credit-agents-warehouse` | `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD` |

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
# As the warehouse owner: WAREHOUSE_* plus EMBEDDINGS_BACKEND as in the agents ConfigMap.
python -m ai_platform.agents.rag ingest
# Least privilege for the MCP servers (needs the ingestion and RAG tables).
psql "$WAREHOUSE_ADMIN_URL" -v ON_ERROR_STOP=1 -f ai_platform/agents/rag/reader_role.sql \
  -c 'grant credit_agents_reader to credit_agents'
kubectl apply -k infra/kubernetes/agents
kubectl get agents.api.kagent.dev -n credit-agents
```

The kagent API and UI run with the chart's default `insecure` authentication: keep them cluster-internal
until an OIDC proxy is configured.
