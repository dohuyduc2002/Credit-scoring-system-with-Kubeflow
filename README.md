# Credit Scoring Data & AI Platform

An end-to-end credit underwriting platform on Kubernetes, built on the
[Home Credit Default Risk](https://www.kaggle.com/competitions/home-credit-default-risk/data) schema. Batch files and
live database changes become point-in-time features; Kubeflow trains the model and KServe serves it; and agents review
risky applications and answer portfolio questions with cited evidence, while a person makes the decisions.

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

Two agent systems share the gateways, and in both a person decides.

**Credit reviews (kagent).** A risk alert or an analyst starts a review. A kagent coordinator delegates to three
specialists (risk, policy, monitoring), whose tools are two read-only MCP servers.

- **Evidence, not prose.** The review service reads the score, features and policy passages itself. A report whose score
  or citations disagree with that evidence is rejected.
- **A person decides.** Agents only recommend. The analyst's decision is stored with their name in `ops.credit_reviews`.

**Portfolio analytics (LangChain and LangGraph).** An analyst asks, for example, "why did the default rate change last
month?" The agent turns that into hypotheses and a query plan, tests them on the dbt metrics, and writes an insight. If
the analyst approves, the result becomes a Metabase dashboard.

```text
scope → hypothesize → plan → [approve] → analyse → validate → insight → [approve] → dashboard → [approve] → publish
```

![A dashboard published by the analytics agent](docs/images/analytics_dashboard.png)

- **Governed metrics only.** The agent never writes SQL. `semantic-mcp` compiles metric names through MetricFlow, hides
  small groups, and returns aggregates only.
- **Code does the arithmetic and checks it.** Results are reconciled with a second, differently shaped query. Every number
  in an insight must cite a result cell and match it, and causal wording is refused.
- **Strategies are skills.** Trend, segment, root-cause and concentration analysis are `SKILL.md` files, loaded when chosen.
- **Runs survive restarts.** LangGraph checkpoints in PostgreSQL hold a run while it waits at a gate.

**Context is modelled too.** MetricFlow stays the only source of numbers. The text the agent may read (policy
sections, metric definitions, gold table caveats) is built by dbt with
[`dbt_context_engineering`](https://docs.getdbt.com/blog/dbt-context-engineering) into the `context` database: chunked,
embedded, tested to be verbatim in its source, and searched with `semantic-mcp`'s `search_context`.

**Two gateways.** agentgateway decides who may call: a key and tool allow-list per agent, limits, timeouts and traces.
Bifrost decides which model answers. NetworkPolicies block the direct paths.

| Traffic | Model |
|---|---|
| Credit reviews (applicant data) | self-hosted vLLM only, even when it is down |
| Portfolio analytics (aggregates) | an external OpenAI-compatible API; self-hosted when that fails or has no key |

**Evaluation.** Golden cases cover grounding, tool choice, refusal and prompt injection.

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
| Agent context | dbt_context_engineering 0.2 on ClickHouse (own macros), MetricFlow definitions, `search_context` over MCP |
| Streaming | Strimzi 1.4 (Kafka 4.3), Debezium 3.8, Flink 2.4, Avro with a schema registry |
| ML | Kubeflow 26.10, KFP, KServe 0.21, MLflow 3.19, Feast 0.69 on Redis 8.8, scikit-learn, XGBoost, LightGBM |
| Agents | kagent 1.1 on Agent Substrate, LangChain 1.7, LangGraph 1.3, agentgateway 1.8, Bifrost 2.9, MCP, A2A, vLLM, pgvector |
| Platform | Terraform, Istio, KEDA, Jenkins, Prometheus, Grafana, OpenTelemetry, Jaeger, Filebeat |

## Repository structure

```text
├── data_platform/
│   ├── generation/       deterministic Home Credit generator
│   ├── ingestion/        loader, metric publishing, training snapshots, SQL for both databases
│   ├── dbt/              models, tests, snapshot and semantic layer
│   ├── semantic/         MCP server over the dbt metrics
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
│   ├── agents/           MCP servers, RAG, credit reviews, evaluations
│   └── analytics/        LangGraph analytics agent, its skills, API and evaluations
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
| `--profile analytics` | the analytics agent, its metrics server and Bifrost |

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

The analytics profile needs a model: point `SELF_HOSTED_LLM_URL` at any OpenAI-compatible server that supports tool
calls, or set the external API's address and model name in `infra/kubernetes/llm-gateway/config.json` and its key in `.env`.
Then ask a question, and approve each step with the `gate` and `ref` that the answer shows:

```bash
curl -H "Authorization: Bearer $ANALYST_TOKEN" -H 'Content-Type: application/json' http://localhost:8090/v1/analyses \
  -d "{\"request_id\": \"$(uuidgen)\", \"question\": \"Why did the default rate change last month?\"}"
```

Kubeflow, KServe and the credit-review agents need a cluster and are not in the Compose stack.

### Run the tests

Needs [`uv`](https://docs.astral.sh/uv/), Java 17+, PostgreSQL 16+ with pgvector, `redis-server` and the binaries that
`infra/jenkins/install-tools.sh` installs. The suites start their own temporary servers.

```bash
make test-data          # or: orchestration ml features streaming agents analytics integration infra
make test               # all of them
```

### Install on a cluster

```bash
terraform -chdir=infra/terraform/gke init && terraform -chdir=infra/terraform/gke apply
make images push-images                             # the manifests use docker.io/microwave1005/*:0.1.0
export DEX_USER_PASSWORD_HASH=...                   # see infra/kubeflow/README.md
infra/install.sh all                                # or single steps, e.g. infra/install.sh streaming
```

kagent 1.1 needs Kubernetes feature gates that standard GKE does not offer, and nodes with cgroup v2; the
[agent installation guide](infra/helm/kagent/README.md) lists the requirements. Everything before the `agents` step works without them.

### Component guides

[Data platform](data_platform/README.md) · [Orchestration](data_platform/orchestration/README.md) ·
[Kubeflow](infra/kubeflow/README.md) · [Agent installation](infra/helm/kagent/README.md) ·
[Analytics agent](ai_platform/analytics/README.md) · [Agent tests](tests/agents/README.md) · [Moving from the 2025 version](docs/MIGRATION.md)

## Verification

Checked locally on 2026-12-25, on synthetic data:

| What | Result |
|---|---|
| Test suites | 870 tests pass, against real ClickHouse, PostgreSQL, Redis, Kafka, Flink, agentgateway and Bifrost |
| Whole chain (`make test-integration`) | data, training, promotion, features, scoring, a streamed change, a risk alert and an analyst's decision agree with each other |
| Compose stack | batch, streaming and OpenMetadata services start from empty volumes; the data pipelines and the catalogue run finish. The catalogue was run with streaming off, so its Kafka, Kafka Connect and Flink steps were skipped |
| Analytics agent | five questions went from API to published Metabase dashboard through agentgateway, Bifrost, `semantic-mcp` and ClickHouse, with a scripted model behind the real API format. It fell back to the second model when the first was down, and kept an approved analysis through a Metabase outage and a restart |
| Model routing | credit-review requests never reached the external model, also when asking for it by name or with the self-hosted model down |
| Streaming | after 500 random changes the merged table has the row count of a direct join (11,127), and the features of all 848 applicants equal a recomputation from the source; one change took 8 seconds to reach ClickHouse |
| Model | logistic regression won; ROC-AUC 0.839 on the test split of the synthetic data |

### On a Kubernetes cluster

`infra/install.sh` steps were run on a single-node [kind](https://kind.sigs.k8s.io/) cluster with Kubernetes 1.36 and
NetworkPolicies enforced, with small resource requests to fit one machine. The trial found defects that the tests had
not, now fixed and covered by tests.

| What | Result |
|---|---|
| Installer | the namespaces, KEDA, secrets, storage, databases, model router, MLflow, features, Strimzi, Flink and Airflow steps completed. `agents` ran before Airflow was installed and stopped where it needs it; the rest of that step was applied by hand. cert-manager, Istio, Knative and KServe came from the pinned Kubeflow manifests |
| Batch and context | the pipeline, run as one Job, passed `dbt build` with 72 checks and no errors |
| Model | trained and promoted through MLflow, served by KServe, and `credit-api` scored an applicant with features from Feast |
| Analytics agent | six questions went to published Metabase dashboards, with a scripted model behind Bifrost |
| Streaming | on one Kafka broker, the 3,344 rows of the merged table matched the source database after a replay |
| Airflow | the six DAGs load without import errors. `dp1`, `dp2` (59 tasks, each dbt model and test in its own pod) and `dp3` succeeded, chained by asset events, on a trial image holding only the `data` and `features` environments. The other three DAGs were not run on the cluster |
| kagent | control plane, custom resources and the three specialists' tool discovery work; **no agent turn ran** (see below) |

Not yet run: a multi-node or managed cluster, OpenMetadata and monitoring on a cluster, Kubeflow Pipelines and the rest
of Kubeflow, the self-hosted model, a real language model (every agent run used a scripted one, so prompt quality is
untested), and the Jenkins and GitHub Actions jobs. kagent's sandbox needs worker nodes with cgroup v2; the test machine
had cgroup v1. The Terraform is checked with `terraform validate` only.

## Known limits

- The self-hosted model is small (Qwen3-0.6B on CPU). As the analytics fallback it may be too slow or fail to write a valid
  plan; the run then stops and says why. Use a larger model for real work.
- A published dashboard reruns its queries on live data, so its figures can later differ from the approved ones.
- Small groups are hidden within one query. Comparing several queries can still isolate a few records.
- MetricFlow's ClickHouse support is experimental upstream. Its results are compared with hand-written SQL in the tests.
- `search_context` uses a free offline embedding by default. It matches words and parts of words, not meaning: it knows
  no synonyms ("rejection letter" does not find the notice of decline), and "affordable instalment" ranks the
  affordability policy third, after the instalment metric and table. Set a real embedding model for meaning (see the data
  platform guide).
- Nothing alerts on `credit.dlq`. A record the stream cannot process waits there until someone looks.
- The kagent UI and its A2A endpoint have no login; NetworkPolicies are what protects them.
- The model uses gender and family status, as the original project did. Whether that is lawful depends on the jurisdiction:
  review it before any real use. Agents are not allowed to argue from them.
- The approval threshold is a business choice. On the synthetic data it declines about a third of applicants.
- `application_date` is synthetic: the Kaggle data has no real dates.

## License

See [LICENSE](LICENSE).
