"""Re-index the credit policy documents for retrieval (unchanged chunks are skipped by hash)."""

from __future__ import annotations

from airflow.sdk import dag, task
from common import DEFAULT_ARGS, START_DATE, run_module


@dag(
    schedule="43 2 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["agents", "rag"],
)
def rag_policy_ingestion() -> None:
    @task
    def ingest_policies() -> None:
        run_module("agents", "ai_platform.agents.rag", ["ingest"])

    ingest_policies()


rag_policy_ingestion()
