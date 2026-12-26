# Integration test: the whole chain

One test, `test_platform.py`, that joins the components the other suites test separately. Every component
runs as its own processes, from its own lock file, against real ClickHouse, PostgreSQL, Redis, Kafka and
agentgateway.

1. generation, load, dbt build, publish-metrics, publish-serving, export-snapshot.
2. Training on that snapshot (one Optuna trial per candidate) and promotion in a local MLflow.
3. Feast apply and materialize (the loan history), both Feast servers, the KServe predictor and transformer.
4. The feature writer consumes application and bureau features from Kafka, as the Flink job would publish them;
   an applicant is unknown until then. Then a newer and an older bureau record.
5. RAG ingest, both MCP servers, agentgateway with the deployed configuration, the review API and worker
   (a risk alert through Kafka), the drift job and the monitoring tools.

## Run

```bash
make test-integration
```

Needs uv, Java 17+, PostgreSQL server binaries with pgvector, `redis-server`, ClickHouse (`PATH` or
`CLICKHOUSE_BINARY`), agentgateway 1.8.1 (`PATH` or `AGENTGATEWAY_BIN`) and Apache Kafka 4.x
(`KAFKA_HOME`; the Makefile downloads it). A missing tool fails the run; nothing is skipped.
`test.sh` builds one virtualenv per component (under `CREDIT_VENVS` if set). The logs of every process are
in pytest's temporary directory.

## Not covered

- Debezium and the Flink job (`tests/streaming/e2e`): the feature records, with gold's values, and the alert
  are produced by the test.
- A language model and kagent: the scripted model and the stand-in agent of `tests/agents` are used, and
  embeddings are the hashing ones.
- The schema registry is the stand-in of `tests/streaming`.
- Kubernetes, KServe's controller, Airflow and Kubeflow Pipelines: the same entry points run as local
  processes.
