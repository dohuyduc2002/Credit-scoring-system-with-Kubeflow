"""Daily drift check over the prediction log; retrains through KFP only when drift is found."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, dag, get_current_context, task
from common import DEFAULT_ARGS, START_DATE, TRAINING_SNAPSHOT, last_json, run_module


@dag(
    schedule="17 3 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=2),
    params={
        "window_days": Param(7, type="integer", minimum=1),
        "snapshot_uri": Param(None, type=["null", "string"]),
    },
    tags=["ml", "monitoring"],
)
def model_monitoring() -> None:
    @task
    def compute_drift() -> dict[str, Any]:
        context = get_current_context()
        end = context["dag_run"].run_after
        start = end - timedelta(days=context["params"]["window_days"])
        output = run_module(
            "ml",
            "ai_platform.ml.monitoring",
            ["--window-start", start.isoformat(), "--window-end", end.isoformat()],
        )
        report = last_json(output)
        if not isinstance(report.get("drifted"), bool):
            raise TypeError(f"drift report has no boolean 'drifted': {report}")
        return report

    @task.branch
    def decide(report: dict[str, Any]) -> str:
        return "submit_retraining" if report["drifted"] else "no_retraining"

    # KFP submission is not idempotent, so it is never retried automatically.
    @task(retries=0, inlets=[TRAINING_SNAPSHOT])
    def submit_retraining() -> None:
        context = get_current_context()
        snapshot_uri = context["params"]["snapshot_uri"]
        if not snapshot_uri:
            events = context["inlet_events"][TRAINING_SNAPSHOT]
            if not events:
                raise ValueError("no training snapshot yet: run dp3_training_snapshot first")
            snapshot_uri = events[-1].extra["snapshot_uri"]
        run_module("ml", "ai_platform.ml.pipelines.submit", ["run", "--snapshot-uri", snapshot_uri])

    decide(compute_drift()) >> [submit_retraining(), EmptyOperator(task_id="no_retraining")]


model_monitoring()
