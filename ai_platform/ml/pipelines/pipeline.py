"""The ``credit-underwriting-training`` pipeline.

Components run from the ``ai_platform/ml`` image, so nothing is installed at run time.
Object-store and tracking credentials come from Kubernetes Secrets, never from parameters.
"""

import os

from kfp import dsl, kubernetes
from kfp.dsl import Artifact, Dataset, Input, Metrics, Model, Output

PIPELINE_NAME = "credit-underwriting-training"
IMAGE = os.getenv("CREDIT_ML_IMAGE", "docker.io/microwave1005/credit-ml:0.1.0")

LAKE_SECRET = "lake-credentials"
MLFLOW_SECRET = "mlflow-credentials"


def component(func):
    return dsl.component(base_image=IMAGE, install_kfp_package=False)(func)


@component
def validate_snapshot(snapshot_uri: str, snapshot: Output[Dataset]):
    from pathlib import Path

    from ai_platform.ml.pipelines import steps

    snapshot.metadata.update(steps.validate_snapshot(snapshot_uri, Path(snapshot.path)))


@component
def train_candidate(
    candidate: str,
    trials: int,
    experiment: str,
    tracking_uri: str,
    snapshot: Input[Dataset],
    model: Output[Model],
    summary: Output[Artifact],
):
    from pathlib import Path

    import mlflow

    from ai_platform.ml.pipelines import steps

    mlflow.set_tracking_uri(tracking_uri)
    steps.train(
        candidate, trials, experiment, Path(snapshot.path), Path(model.path), Path(summary.path)
    )


@component
def select_model(
    baseline_model: Input[Model],
    baseline_summary: Input[Artifact],
    logreg_model: Input[Model],
    logreg_summary: Input[Artifact],
    xgb_model: Input[Model],
    xgb_summary: Input[Artifact],
    lgbm_model: Input[Model],
    lgbm_summary: Input[Artifact],
    model: Output[Model],
    summary: Output[Artifact],
):
    from pathlib import Path

    from ai_platform.ml.pipelines import steps

    models = [baseline_model, logreg_model, xgb_model, lgbm_model]
    summaries = [baseline_summary, logreg_summary, xgb_summary, lgbm_summary]
    model.metadata["candidate"] = steps.select(
        [Path(m.path) for m in models],
        [Path(s.path) for s in summaries],
        Path(model.path),
        Path(summary.path),
    )


@component
def evaluate_and_register(
    snapshot: Input[Dataset],
    model: Input[Model],
    summary: Input[Artifact],
    tracking_uri: str,
    metrics: Output[Metrics],
):
    from pathlib import Path

    import mlflow

    from ai_platform.ml.pipelines import steps

    mlflow.set_tracking_uri(tracking_uri)
    result = steps.evaluate_and_register(Path(snapshot.path), Path(model.path), Path(summary.path))
    for name, value in result["test"].items():
        metrics.log_metric(f"test_{name}", value)
    metrics.metadata["model_version"] = result["model_version"]


def _configure(task: dsl.PipelineTask, cpu: str, memory: str) -> None:
    task.set_caching_options(False)
    task.set_env_variable("CREDIT_ML_IMAGE", IMAGE)
    task.set_cpu_request(cpu).set_cpu_limit("2")
    task.set_memory_request(memory).set_memory_limit("4Gi")
    kubernetes.use_secret_as_env(
        task,
        secret_name=LAKE_SECRET,
        secret_key_to_env={
            key: key for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL")
        },
    )
    # MLflow artifacts may live in the same store; tracking authentication is optional.
    kubernetes.use_secret_as_env(
        task,
        secret_name=MLFLOW_SECRET,
        secret_key_to_env={
            key: key for key in ("MLFLOW_TRACKING_USERNAME", "MLFLOW_TRACKING_PASSWORD")
        },
        optional=True,
    )


@dsl.pipeline(name=PIPELINE_NAME, description="Train, compare and register the credit scorer.")
def credit_underwriting_training(
    snapshot_uri: str,
    mlflow_tracking_uri: str = "http://mlflow.mlflow:5000",
    experiment: str = "credit-underwriting",
    trials: int = 20,
):
    data = validate_snapshot(snapshot_uri=snapshot_uri)
    _configure(data, "250m", "1Gi")

    trained = {}
    for name in ("baseline", "logreg", "xgb", "lgbm"):
        task = train_candidate(
            candidate=name,
            trials=trials,
            experiment=experiment,
            tracking_uri=mlflow_tracking_uri,
            snapshot=data.outputs["snapshot"],
        )
        task.set_display_name(f"train-{name}")
        _configure(task, "1", "2Gi")
        trained[name] = task

    winner = select_model(
        **{
            f"{name}_{output}": task.outputs[output]
            for name, task in trained.items()
            for output in ("model", "summary")
        }
    )
    _configure(winner, "250m", "512Mi")

    registered = evaluate_and_register(
        snapshot=data.outputs["snapshot"],
        model=winner.outputs["model"],
        summary=winner.outputs["summary"],
        tracking_uri=mlflow_tracking_uri,
    )
    _configure(registered, "500m", "2Gi")
