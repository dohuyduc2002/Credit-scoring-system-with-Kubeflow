import mlflow
import pytest

from ai_platform.ml import tracking


def register(auc: float, brier: float = 0.07, snapshot: str = "s1") -> str:
    """A registry version with test results; the gate never needs to load the model."""
    client = mlflow.MlflowClient()
    with mlflow.start_run() as run:
        mlflow.log_text("x", "model/MLmodel")
    if not client.search_registered_models():
        client.create_registered_model(tracking.MODEL_NAME)
    version = client.create_model_version(
        tracking.MODEL_NAME, f"{run.info.artifact_uri}/model", run.info.run_id
    ).version
    for key, value in (("test_roc_auc", auc), ("test_brier", brier), ("snapshot_sha256", snapshot)):
        client.set_model_version_tag(tracking.MODEL_NAME, version, key, str(value))
    client.set_registered_model_alias(tracking.MODEL_NAME, "challenger", version)
    return str(version)


def champion() -> str:
    client = mlflow.MlflowClient()
    return str(client.get_model_version_by_alias(tracking.MODEL_NAME, "champion").version)


def test_gate_and_rollback(fresh_tracking, capsys):
    mlflow.set_experiment("gate")
    weak = register(0.55)
    assert tracking.main(["promote"]) == 1  # below the floor, no champion yet
    first = register(0.74)
    assert tracking.main(["promote"]) == 0 and champion() == first

    register(0.73)
    assert tracking.promote()["failures"] and champion() == first
    register(0.75, brier=0.09)
    assert not tracking.promote()["promoted"] and champion() == first

    better = register(0.76)
    assert tracking.promote()["champion_before"] == first and champion() == better
    assert tracking.rollback() == {"champion": first, "rolled_back_from": better}
    assert champion() == first != weak


def test_models_tested_on_different_data_are_not_compared(fresh_tracking):
    mlflow.set_experiment("gate")
    register(0.74)
    tracking.promote()
    register(0.80, snapshot="s2")
    with pytest.raises(LookupError, match="--snapshot-uri"):
        tracking.promote()


def test_rescoring_on_a_common_snapshot_promotes_only_a_better_model(
    trained, tracking_uri, snapshot_dir
):
    client = mlflow.MlflowClient()
    current = champion()
    source = client.get_model_version(tracking.MODEL_NAME, current)
    copy = client.create_model_version(tracking.MODEL_NAME, source.source, source.run_id).version
    client.set_registered_model_alias(tracking.MODEL_NAME, "challenger", copy)
    try:
        # Identical models score identically on the same rows, so the gate passes on a tie.
        result = tracking.promote(tracking.Gate(min_auc=0.99), str(snapshot_dir))
        assert result["failures"] == [result["failures"][0]] and "floor" in result["failures"][0]
    finally:
        client.delete_model_version(tracking.MODEL_NAME, copy)
    assert champion() == current
