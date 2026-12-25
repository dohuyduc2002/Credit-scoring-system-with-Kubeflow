import json
import shutil

import mlflow
import numpy as np
import pytest

from ai_platform.ml import tracking
from ai_platform.ml.contract import load_contract
from ai_platform.ml.data import fetch_snapshot, load_snapshot
from ai_platform.ml.evaluation import evaluate, ks_threshold
from ai_platform.ml.training import select_best


def test_ks_threshold_separates_the_classes():
    y = [0, 0, 0, 1, 1]
    probability = [0.1, 0.2, 0.6, 0.55, 0.9]
    ks, threshold = ks_threshold(y, probability)
    assert ks == pytest.approx(2 / 3) and threshold == 0.55
    assert evaluate(y, probability, threshold)["decline_rate"] == 0.6


def test_selection_uses_validation_auc_and_prefers_the_simpler_model_on_ties():
    assert select_best({"baseline": 0.5, "logreg": 0.7, "xgb": 0.7, "lgbm": 0.6}) == "logreg"


@pytest.mark.parametrize("damage", ["data", "contract"])
def test_snapshot_that_does_not_match_its_manifest_is_rejected(snapshot_dir, tmp_path, damage):
    copy = shutil.copytree(snapshot_dir, tmp_path / "copy")
    if damage == "data":
        (copy / "test.parquet").write_bytes((copy / "validation.parquet").read_bytes())
    else:
        manifest = json.loads((copy / "manifest.json").read_text())
        manifest["contract_sha256"] = "0" * 64
        (copy / "manifest.json").write_text(json.dumps(manifest))
    fetched = fetch_snapshot(copy.as_uri(), tmp_path / "work")
    with pytest.raises(ValueError, match="checksum|contract"):
        load_snapshot(fetched, load_contract())


def test_training_registers_a_single_pipeline_with_lineage(trained, tracking_uri):
    client = mlflow.MlflowClient()
    version = client.get_model_version_by_alias(tracking.MODEL_NAME, "champion")
    assert str(version.version) == trained["model_version"]
    assert version.tags["snapshot_id"] == "snap-1"
    run = client.get_run(version.run_id)
    assert {"snapshot_sha256", "contract_sha256", "git_sha", "image"} <= set(run.data.tags)
    assert run.data.metrics["test_roc_auc"] == pytest.approx(trained["test"]["roc_auc"])

    info = mlflow.models.get_model_info(f"models:/{tracking.MODEL_NAME}/{version.version}")
    assert info.metadata["decision_threshold"] == pytest.approx(trained["threshold"])
    assert info.signature.inputs.input_names() == list(load_contract().features)

    model = mlflow.sklearn.load_model(f"models:/{tracking.MODEL_NAME}/{version.version}")
    assert [name for name, _ in model.steps] == ["binning", "selector", "classifier"]
    empty = load_contract().frame([dict.fromkeys(load_contract().features)])
    assert 0 < model.predict_proba(empty)[0, 1] < 1
    artifacts = {a.path for a in client.list_artifacts(version.run_id, "report")}
    assert artifacts == {"report/shap_summary.json", "report/shap_summary.png"}


def test_the_winner_learns_the_signal_and_only_it_is_scored_on_test(trained, tracking_uri):
    validation = {name: m["roc_auc"] for name, m in trained["validation"].items()}
    assert set(validation) == {"baseline", "logreg", "xgb", "lgbm"}
    assert validation["baseline"] == 0.5
    assert trained["winner"] == select_best(validation) and validation[trained["winner"]] > 0.7
    runs = mlflow.search_runs(experiment_names=["credit-underwriting"], output_format="list")
    assert [r.data.tags["candidate"] for r in runs if "test_roc_auc" in r.data.metrics] == [
        trained["winner"]
    ]
    assert np.isfinite(list(trained["test"].values())).all()
