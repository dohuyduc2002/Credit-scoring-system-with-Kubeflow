"""Catalogue the warehouse, application database, streaming, dbt, Airflow, Metabase and MLflow
in OpenMetadata."""

from __future__ import annotations

import os
import subprocess
import tempfile
from pathlib import Path

from airflow.sdk import chain, dag, task
from airflow.sdk.exceptions import AirflowSkipException
from common import (
    DBT_DIR,
    DEFAULT_ARGS,
    PROJECT_ROOT,
    START_DATE,
    dbt_executable,
    python_for,
    run_module,
)

WORKFLOW_DIR = PROJECT_ROOT / "data_platform/metadata/openmetadata"
# (file, `metadata` CLI sub-command). Order matters: later workflows attach to earlier entities.
WORKFLOWS = (
    ("clickhouse_metadata", "ingest"),
    ("app_postgres_metadata", "ingest"),
    ("kafka", "ingest"),
    ("kafka_connect", "ingest"),
    ("flink", "ingest"),
    ("dbt", "ingest"),
    ("clickhouse_lineage", "ingest"),
    ("clickhouse_usage", "usage"),
    ("clickhouse_profiler", "profile"),
    ("airflow", "ingest"),
    ("metabase", "ingest"),
    ("mlflow", "ingest"),
)
# Streaming is optional: these workflows are skipped where its address is not configured.
STREAMING = {
    "kafka": "KAFKA_BOOTSTRAP_SERVERS",
    "kafka_connect": "KAFKA_CONNECT_URL",
    "flink": "FLINK_REST_URL",
}


def require(variable: str) -> None:
    if not os.environ.get(variable):
        raise AirflowSkipException(f"{variable} is not set: streaming is not deployed here")


def metadata_cli(name: str, command: str, env: dict[str, str] | None = None) -> None:
    cli = Path(python_for("om")).with_name("metadata")
    workflow = WORKFLOW_DIR / f"{name}.yaml"
    # Airflow gives tasks an invalid database URL so that they cannot reach its database. The
    # connector for Airflow imports `airflow`, which stops on that URL, and then uses only REST.
    env = {
        **(env or os.environ),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////tmp/unused-airflow.db",
    }
    subprocess.run([str(cli), command, "-c", str(workflow)], env=env, check=True)


@dag(
    schedule="11 4 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    # A skipped streaming task must not skip what follows it.
    default_args={**DEFAULT_ARGS, "trigger_rule": "none_failed"},
    tags=["metadata"],
)
def openmetadata_ingestion() -> None:
    @task
    def apply_governance() -> None:
        run_module("om", "data_platform.metadata.openmetadata.governance", ["apply"])

    @task
    def run_workflow(name: str, command: str) -> None:
        if name in STREAMING:
            require(STREAMING[name])
        metadata_cli(name, command)

    @task
    def stream_lineage() -> None:
        require("KAFKA_BOOTSTRAP_SERVERS")
        run_module("om", "data_platform.metadata.openmetadata.governance", ["stream-lineage"])

    @task
    def dbt() -> None:
        """Produce fresh dbt artifacts and ingest them in the same task (same filesystem)."""
        with tempfile.TemporaryDirectory() as artifacts:
            env = {**os.environ, "DBT_PROFILES_DIR": str(DBT_DIR), "DBT_ARTIFACTS_DIR": artifacts}
            target = ["--target-path", artifacts]
            # `docs generate` writes catalog.json; `test` then writes run_results.json.
            subprocess.run(
                [dbt_executable(), "docs", "generate", *target], cwd=DBT_DIR, env=env, check=True
            )
            tests = subprocess.run(
                [dbt_executable(), "test", *target], cwd=DBT_DIR, env=env, check=False
            )
            # Exit 1 means failing tests: those results are exactly what the catalog should show.
            if tests.returncode not in (0, 1):
                tests.check_returncode()
            metadata_cli("dbt", "ingest", env)

    @task
    def data_quality() -> None:
        run_module("om", "data_platform.metadata.openmetadata.data_quality", [])

    tasks = [
        dbt() if name == "dbt" else run_workflow.override(task_id=name)(name, command)
        for name, command in WORKFLOWS
    ]
    # Governance and quality suites attach to tables, so they follow both database crawls.
    databases, streaming, warehouse, others = tasks[:2], tasks[2:5], tasks[5:9], tasks[9:]
    chain(
        *databases,
        apply_governance(),
        *streaming,
        stream_lineage(),
        *warehouse,
        data_quality(),
        *others,
    )


openmetadata_ingestion()
