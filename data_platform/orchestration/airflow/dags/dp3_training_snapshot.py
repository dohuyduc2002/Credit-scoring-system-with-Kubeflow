"""Export the chronological training snapshot whenever gold has been rebuilt."""

from __future__ import annotations

import os

from airflow.sdk import dag, get_current_context, task
from common import (
    DEFAULT_ARGS,
    GOLD,
    START_DATE,
    TRAINING_SNAPSHOT,
    last_json,
    run_module,
)


@dag(
    schedule=[GOLD],
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["data", "ml"],
)
def dp3_training_snapshot() -> None:
    @task(outlets=[TRAINING_SNAPSHOT])
    def export_snapshot() -> str:
        destination = os.environ.get("SNAPSHOT_URI")  # default: the lake bucket
        options = ["--dest", destination] if destination else []
        output = run_module("data", "data_platform.ingestion", ["export-snapshot", *options])
        location = last_json(output)["location"]
        # model_monitoring reads this from the asset event to retrain on the latest snapshot.
        get_current_context()["outlet_events"][TRAINING_SNAPSHOT].extra = {"snapshot_uri": location}
        return location

    export_snapshot()


dp3_training_snapshot()
