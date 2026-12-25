"""Build silver, gold and the agents' search context in ClickHouse with dbt (tests after each
model), publish the metrics, copy them to the application database, then load the online feature
store.

dbt never reads bronze while dp1 is swapping its partitions (see dp1_landing_to_bronze)."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

from airflow.sdk import chain, dag, get_current_context, task
from common import (
    BRONZE,
    DBT_DIR,
    DEFAULT_ARGS,
    GOLD,
    START_DATE,
    dbt_executable,
    run_module,
)
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, LoadMode, TestBehavior

# Built into the image with `dbt parse`, so parsing this file never starts dbt.
MANIFEST = Path(os.environ.get("DBT_MANIFEST_PATH") or DBT_DIR / "target/manifest.json")


@dag(
    schedule=[BRONZE],
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=3),
    tags=["data", "dbt", "gold"],
)
def dp2_bronze_to_gold() -> None:
    transform = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            dbt_project_path=DBT_DIR,
            manifest_path=MANIFEST,
            project_name="credit_platform",
            install_dbt_deps=False,
        ),
        profile_config=ProfileConfig(
            profile_name="credit_platform",
            target_name=os.environ.get("DBT_TARGET", "warehouse"),
            profiles_yml_filepath=DBT_DIR / "profiles.yml",
        ),
        execution_config=ExecutionConfig(
            dbt_executable_path=dbt_executable(),
            invocation_mode=InvocationMode.SUBPROCESS,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_EACH,
            # Tests spanning several models run once all of their parents are built.
            should_detach_multiple_parents_tests=True,
            emit_datasets=False,
        ),
    )

    @task.sensor(poke_interval=60, timeout=3 * 3600, mode="reschedule")
    def wait_for_load() -> bool:
        ti = get_current_context()["ti"]
        loading = ti.get_ti_count(
            "dp1_landing_to_bronze",
            task_ids=["load_bronze"],
            states=["running", "up_for_retry"],
        )
        return loading == 0

    # The policies ship with the image; dbt models them for search with the metric definitions.
    @task
    def load_policies() -> None:
        run_module("data", "data_platform.ingestion", ["load-policies"])

    @task
    def publish_metrics() -> None:
        run_module("data", "data_platform.ingestion", ["publish-metrics"])

    @task
    def publish_serving() -> None:
        run_module("data", "data_platform.ingestion", ["publish-serving"])

    @task
    def apply_features() -> None:
        run_module("features", "ai_platform.features", ["apply"])

    # Last, so that consumers of gold only run once the serving stores are up to date.
    @task(outlets=[GOLD])
    def materialize_features() -> None:
        run_module("features", "ai_platform.features", ["materialize"])

    chain(
        wait_for_load(),
        transform,
        publish_metrics(),
        publish_serving(),
        apply_features(),
        materialize_features(),
    )
    load_policies() >> transform


dp2_bronze_to_gold()
