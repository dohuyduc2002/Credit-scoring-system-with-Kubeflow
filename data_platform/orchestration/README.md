# Orchestration

Airflow 3.4.1 DAGs in `airflow/dags`. Tests (DAG import and runs, dbt through Cosmos on a
throwaway ClickHouse, PostgreSQL and Redis, compose stack, Metabase and OpenMetadata configuration), from the
repository root:

```bash
data_platform/orchestration/test.sh
```

Requirements and options are at the top of the script.
