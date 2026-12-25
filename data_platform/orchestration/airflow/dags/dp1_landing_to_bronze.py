"""Load one landing batch into the bronze schema (idempotent per batch_id).

The loader swaps bronze partitions table by table, so it never runs while dbt reads them: it waits
for a running dp2, and dp2 waits for a running load.
"""

from __future__ import annotations

from airflow.sdk import Param, dag, get_current_context, task
from common import BRONZE, DEFAULT_ARGS, START_DATE, landing_uri, run_module

# Prints whether <source>/manifest.json exists, using the loader's own storage layer.
_DELIVERED = (
    "import sys; from data_platform import storage; "
    "fs, root = storage.resolve(sys.argv[1]); print(storage.exists(fs, root + '/manifest.json'))"
)


@dag(
    schedule="23 1 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"batch_id": Param(None, type=["null", "string"], description="Default: run date")},
    tags=["data", "bronze"],
)
def dp1_landing_to_bronze() -> None:
    @task.short_circuit
    def find_batch() -> dict[str, str] | None:
        """Skip the run (and everything downstream) when nothing was delivered."""
        context = get_current_context()
        batch_id = context["params"]["batch_id"] or context["dag_run"].run_after.strftime(
            "%Y-%m-%d"
        )
        source = f"{landing_uri().rstrip('/')}/{batch_id}"
        if run_module("data", "-c", [_DELIVERED, source]).split()[-1] != "True":
            return None
        return {"batch_id": batch_id, "source": source}

    @task.sensor(poke_interval=60, timeout=3 * 3600, mode="reschedule")
    def wait_for_transform() -> bool:
        ti = get_current_context()["ti"]
        return ti.get_dr_count("dp2_bronze_to_gold", states=["running"]) == 0

    @task(outlets=[BRONZE])
    def load_bronze(batch: dict[str, str]) -> None:
        run_module(
            "data",
            "data_platform.ingestion",
            ["load", "--source", batch["source"], "--batch-id", batch["batch_id"]],
        )

    batch = find_batch()
    load = load_bronze(batch)
    batch >> wait_for_transform() >> load


dp1_landing_to_bronze()
