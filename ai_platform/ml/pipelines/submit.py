"""Start or schedule the training pipeline.

python -m ai_platform.ml.pipelines.submit --snapshot-uri s3://credit-lake/snapshots/training/ID
python -m ai_platform.ml.pipelines.submit schedule --snapshot-uri ... --cron "0 0 3 * * 1"
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

import kfp

from ai_platform.ml.pipelines.auth import create_client
from ai_platform.ml.pipelines.compile import COMPILED
from ai_platform.ml.pipelines.pipeline import PIPELINE_NAME


def upload_version(client: kfp.Client, namespace: str) -> tuple[str, str]:
    """Upload the compiled pipeline; a version is named after its content, so it is reused."""
    name = "v-" + hashlib.sha256(COMPILED.read_bytes()).hexdigest()[:12]
    pipeline_id = client.get_pipeline_id(PIPELINE_NAME, namespace=namespace)
    if pipeline_id is None:
        pipeline_id = client.upload_pipeline(
            str(COMPILED), pipeline_name=PIPELINE_NAME, namespace=namespace
        ).pipeline_id
    page_token = ""
    while True:
        page = client.list_pipeline_versions(pipeline_id, page_token=page_token, page_size=100)
        for version in page.pipeline_versions or []:
            if version.display_name == name:
                return pipeline_id, version.pipeline_version_id
        if not (page_token := page.next_page_token):
            break
    version = client.upload_pipeline_version(str(COMPILED), name, pipeline_id=pipeline_id)
    return pipeline_id, version.pipeline_version_id


def submit(client: kfp.Client, args: argparse.Namespace) -> dict:
    pipeline_id, version_id = upload_version(client, args.namespace)
    experiment = client.create_experiment(args.experiment, namespace=args.namespace)
    params = {
        "snapshot_uri": args.snapshot_uri,
        "mlflow_tracking_uri": args.mlflow_tracking_uri,
        "experiment": args.experiment,
        "trials": args.trials,
    }
    common = {
        "experiment_id": experiment.experiment_id,
        "job_name": args.job_name,
        "pipeline_id": pipeline_id,
        "version_id": version_id,
        "params": params,
    }
    if args.command == "schedule":
        run = client.create_recurring_run(cron_expression=args.cron, no_catchup=True, **common)
        return {"recurring_run_id": run.recurring_run_id}
    run = client.run_pipeline(**common)
    if args.wait:
        state = client.wait_for_run_completion(run.run_id, args.wait).state
        if state != "SUCCEEDED":
            raise SystemExit(f"run {run.run_id} ended in state {state}")
    return {"run_id": run.run_id}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", nargs="?", choices=("run", "schedule"), default="run")
    parser.add_argument("--snapshot-uri", required=True)
    parser.add_argument(
        "--host", default=os.getenv("KFP_ENDPOINT", "http://ml-pipeline.kubeflow:8888")
    )
    parser.add_argument("--auth", choices=("sa", "dex", "none"), default="sa")
    parser.add_argument(
        "--namespace", default=os.getenv("KFP_NAMESPACE", "kubeflow-user-example-com")
    )
    parser.add_argument("--experiment", default="credit-underwriting")
    parser.add_argument("--job-name", default=PIPELINE_NAME)
    parser.add_argument(
        "--mlflow-tracking-uri",
        default=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow.mlflow:5000"),
    )
    parser.add_argument("--trials", type=int, default=20)
    parser.add_argument("--cron", help="schedule: six-field cron expression (with seconds)")
    parser.add_argument(
        "--wait", type=int, metavar="SECONDS", help="run: wait and fail unless it succeeds"
    )
    args = parser.parse_args(argv)
    if (args.command == "schedule") != bool(args.cron):
        parser.error("--cron is required for, and only valid with, schedule")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    print(json.dumps(submit(create_client(args.host, args.auth, args.namespace), args)))


if __name__ == "__main__":
    main()
