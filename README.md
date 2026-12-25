# Credit Scoring Data & AI Platform

An end-to-end credit underwriting platform on Kubernetes, built on the
[Home Credit Default Risk](https://www.kaggle.com/competitions/home-credit-default-risk/data) schema. Batch files and
live database changes become point-in-time features; Kubeflow trains the model and KServe serves it; and agents review
risky applications with cited evidence, while a person makes the decision.

> The bundled data is synthetic, and every figure below comes from a local run on it. This version has not yet been
> deployed to a Kubernetes cluster: see [Verification](#verification).

## Table of contents

- [Architecture](#architecture)
- [Data platform](#data-platform)
- [ML platform](#ml-platform)
- [Agent platform](#agent-platform)
- [Infrastructure and CI/CD](#infrastructure-and-cicd)
- [Technology stack](#technology-stack)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Verification](#verification)
- [Known limits](#known-limits)

## Architecture

![Platform architecture](docs/architecture/diagrams/platform_architecture.png)

Blue is batch, orange streaming, purple the model lifecycle, green online requests and red the agents. The images are
generated with [KubeDiagrams](https://github.com/philippemerle/KubeDiagrams) by `scripts/diagrams/generate.sh`, and tests
check them against the manifests. More detail:

| View | Image |
|---|---|
| Data and ML platform | [data_ml_architecture](docs/architecture/diagrams/data_ml_architecture.png) |
| Streaming | [streaming_architecture](docs/architecture/diagrams/streaming_architecture.png) |
| Agent platform | [agent_architecture](docs/architecture/diagrams/agent_architecture.png) |
| Kubernetes objects per component | [`docs/architecture/diagrams/k8s_*`](docs/architecture/diagrams) |

Names, schemas and interfaces shared by the components are defined once, in the
[platform contract](docs/architecture/PLATFORM_CONTRACT.md).

## Data platform

**Batch (dbt on ClickHouse).** Airflow loads each landing batch into `bronze`, repeatably: the batch's partition is
replaced and the ledger is written last. dbt builds `silver` and `gold` through Cosmos, with tests after every model, an
SCD2 applicant dimension and enforced contracts. MetricFlow computes the published metrics, and Metabase reads them.

![Metabase dashboard on the synthetic data](docs/images/metabase_dashboard.png)

**Streaming (Kafka and Flink).** Debezium captures the loan system's database into Kafka. A PyFlink job merges bureau
credits with their monthly balances, orders changes by log position, honours deletes, and recomputes the applicant's
features. It feeds ClickHouse, the online feature store and the `credit.risk-alerts` topic. Records that cannot be
processed go to `credit.dlq`.

**One definition of a feature.** The stream computes the same six bureau features as the dbt model, and a test compares
the two on the same data.

**Governance.** OpenMetadata holds the catalogue, lineage, owners and data-quality results, configured as code.

## ML platform

**Features.** Feast serves the `gold` features from Redis. The Credit API replaces the bureau features with the streamed
ones when those are newer, and `GET /v1/features/{id}` says which it used.

**Training.** A Kubeflow pipeline validates an immutable, chronologically split snapshot, trains four candidates (a
baseline, logistic regression, XGBoost, LightGBM), selects on validation, evaluates the winner once on the test split and
registers it in MLflow as `challenger`. Promotion to `champion` is a gated release step.

**Serving.** KServe serves the champion, and the Credit API (FastAPI) sits in front of it. Every prediction is logged; a daily
DAG measures drift and starts retraining when it is too large.

## Agent platform

A risk alert or an analyst starts a **credit review**. A kagent coordinator delegates to three specialists (risk, policy,
monitoring), whose tools are two read-only MCP servers.

- **One gateway.** agentgateway is the only path to the LLM and the tools: a key and tool allow-list per agent, token and
  request limits, timeouts, retries and traces. NetworkPolicies block the direct paths.
- **Evidence, not prose.** The review service reads the score, features and policy passages itself. A report whose score
  or citations disagree with that evidence is rejected.
- **A person decides.** Agents only recommend. The analyst's decision is stored with their name in `ops.credit_reviews`.
- **Evaluation.** Golden cases cover grounding, tool choice, refusal and prompt injection.

## Infrastructure and CI/CD

- **Kubeflow 26.10** as a pinned submodule with an overlay that removes upstream's published default credentials.
- **`infra/install.sh`** installs everything in dependency order and generates every secret; none is stored in git.
- **Terraform** for GKE (primary), AKS, and an Azure VM with Jenkins and ELK.
- **Istio Gateway API** publishes the web interfaces at `*.ducdh.com`. Services without their own login (MLflow, Jaeger, the
  Credit API) and the credit reviews accept private networks only.
- **Jenkins** tests what changed, builds and scans images, and releases the model by canary with automatic rollback.
  GitHub Actions runs the same Make targets on pull requests.
- **Observability:** Prometheus, Grafana, OpenTelemetry, Jaeger and Filebeat.

## Technology stack

Versions are pinned in [`versions.yaml`](versions.yaml), and tests fail when a manifest or lock file drifts from it.

| Layer | Technologies |
|---|---|
| Batch data | Airflow 3.4, dbt 1.12 on ClickHouse 26.12, MetricFlow, Metabase 0.66, OpenMetadata 2.1, SeaweedFS |
| Streaming | Strimzi 1.4 (Kafka 4.3), Debezium 3.8, Flink 2.4, Avro with a schema registry |
| ML | Kubeflow 26.10, KFP, KServe 0.21, MLflow 3.19, Feast 0.69 on Redis 8.8, scikit-learn, XGBoost, LightGBM |
| Agents | kagent 1.1 on Agent Substrate, agentgateway 1.8, MCP, A2A, vLLM, pgvector |
| Platform | Terraform, Istio, KEDA, Jenkins, Prometheus, Grafana, OpenTelemetry, Jaeger, Filebeat |

## Repository structure

```text
├── data_platform/
│   ├── generation/       deterministic Home Credit generator
│   ├── ingestion/        loader, metric publishing, training snapshots, SQL for both databases
│   ├── dbt/              models, tests, snapshot and semantic layer
│   ├── streaming/        PyFlink job, feature writer, simulated loan system
│   ├── orchestration/    Airflow DAGs
│   ├── metadata/         OpenMetadata as code
│   ├── bi/               Metabase dashboard as code
│   └── contracts/        contracts of the gold tables
├── ai_platform/
│   ├── features/         Feast definitions and servers
│   ├── ml/               training, Kubeflow pipeline, tracking, drift
│   ├── serving/          KServe model server
│   ├── inference/        Credit API
│   └── agents/           MCP servers, RAG, credit reviews, evaluations
├── infra/                Kubeflow overlay, Helm values, Kubernetes, Terraform, Jenkins, Docker
├── tests/                one suite per component
├── scripts/diagrams/     sources of the architecture images
└── docs/architecture/    contract and images
```

Each Python component has its own `pyproject.toml` and `uv.lock`.

## Getting started

### Run locally

Needs Docker with Compose v2. The default services are the batch platform; the profiles add memory use.

```bash
git clone https://github.com/dohuyduc2002/Credit-scoring-system-with-Kubeflow.git
cd Credit-scoring-system-with-Kubeflow
cp infra/docker/.env.example infra/docker/.env      # fill in the empty values
docker compose -f infra/docker/compose.yaml up -d --build
```

| Add | For |
|---|---|
| `--profile streaming` | loan system, Debezium, Kafka, Flink, feature writer (about 5 GB more) |
| `--profile openmetadata` | the data catalogue (about 4 GB more) |

The pipelines start paused. Turn them on in Airflow (http://localhost:8080, user `admin`, password
`AIRFLOW_ADMIN_PASSWORD`) or with:

```bash
for dag in rag_policy_ingestion dp3_training_snapshot dp2_bronze_to_gold dp1_landing_to_bronze; do
  docker compose -f infra/docker/compose.yaml exec airflow-scheduler airflow dags unpause -y $dag
done
```

After a few minutes the dashboard is filled: http://localhost:3000, with `METABASE_ADMIN_EMAIL` and
`METABASE_ADMIN_PASSWORD`. With the streaming profile, this sends live changes through the loan system:

```bash
docker compose -f infra/docker/compose.yaml --profile streaming run --rm source-init -ec \
  'python -m data_platform.streaming.source replay --rows 1000 --seed 42 --changes 500 --rate 20'
```

Kubeflow, KServe and the agents need a cluster and are not in the Compose stack.

### Run the tests

Needs [`uv`](https://docs.astral.sh/uv/), Java 17+, PostgreSQL 16+ with pgvector, `redis-server` and the binaries that
`infra/jenkins/install-tools.sh` installs. The suites start their own temporary servers.

```bash
make test-data          # or: orchestration ml features streaming agents integration infra
make test               # all of them
```

### Install on a cluster

```bash
terraform -chdir=infra/terraform/gke init && terraform -chdir=infra/terraform/gke apply
make images push-images                             # the manifests use docker.io/microwave1005/*:0.1.0
export DEX_USER_PASSWORD_HASH=...                   # see infra/kubeflow/README.md
infra/install.sh all                                # or single steps, e.g. infra/install.sh streaming
```

kagent 1.1 needs Kubernetes feature gates that standard GKE does not offer; the
[agent installation guide](infra/helm/kagent/README.md) lists them. Everything before the `agents` step works without them.

### Component guides

[Data platform](data_platform/README.md) · [Orchestration](data_platform/orchestration/README.md) ·
[Kubeflow](infra/kubeflow/README.md) · [Agent installation](infra/helm/kagent/README.md) ·
[Agent tests](tests/agents/README.md) · [Moving from the 2025 version](docs/MIGRATION.md)

## Verification

Checked locally on 2026-12-25, on synthetic data:

| What | Result |
|---|---|
| Test suites | 622 tests pass, against real ClickHouse, PostgreSQL, Redis, Kafka, Flink and agentgateway |
| Whole chain (`make test-integration`) | data, training, promotion, features, scoring, a streamed change, a risk alert and an analyst's decision agree with each other |
| Compose stack | batch, streaming and OpenMetadata services start from empty volumes; the data pipelines and the catalogue run finish. The catalogue was run with streaming off, so its Kafka, Kafka Connect and Flink steps were skipped |
| Streaming | after 500 random changes the merged table has the row count of a direct join (11,127), and the features of all 848 applicants equal a recomputation from the source; one change took 8 seconds to reach ClickHouse |
| Model | logistic regression won; ROC-AUC 0.839 on the test split of the synthetic data |

Not yet run: any Kubernetes cluster, the installer against one, Kubeflow Pipelines and KServe controllers, kagent, a real
language model (the agent tests use a scripted one), and the Jenkins and GitHub Actions jobs. The Kubernetes manifests are
checked against their schemas and the Terraform with `terraform validate` only. The Kafka Connect image was tested with its
plugins on Apache's Kafka image instead of Strimzi's.

## Known limits

- MetricFlow's ClickHouse support is experimental upstream. Its results are compared with hand-written SQL in the tests.
- Nothing alerts on `credit.dlq`. A record the stream cannot process waits there until someone looks.
- The kagent UI and its A2A endpoint have no login; NetworkPolicies are what protects them.
- The model uses gender and family status, as the original project did. Whether that is lawful depends on the jurisdiction:
  review it before any real use. Agents are not allowed to argue from them.
- The approval threshold is a business choice. On the synthetic data it declines about a third of applicants.
- `application_date` is synthetic: the Kaggle data has no real dates.

## License

See [LICENSE](LICENSE).
