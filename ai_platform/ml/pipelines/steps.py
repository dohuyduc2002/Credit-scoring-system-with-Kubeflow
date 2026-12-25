"""The work of each pipeline component, on local paths so it is testable without a cluster."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import cloudpickle

from ai_platform.ml import tracking, training
from ai_platform.ml.contract import load_contract
from ai_platform.ml.data import fetch_snapshot, load_snapshot


def validate_snapshot(snapshot_uri: str, output: Path) -> dict:
    snapshot = load_snapshot(fetch_snapshot(snapshot_uri, output), load_contract())
    return {"snapshot_id": snapshot.snapshot_id, "snapshot_sha256": snapshot.sha256}


def train(
    candidate: str, trials: int, experiment: str, snapshot_dir: Path, model: Path, summary: Path
) -> None:
    contract = load_contract()
    snapshot = load_snapshot(snapshot_dir, contract)
    result = training.train_candidate(candidate, snapshot, contract, trials)
    logged = tracking.log_candidate(result, snapshot, contract, experiment)
    model.write_bytes(cloudpickle.dumps(result.pipeline))
    summary.write_text(
        json.dumps(
            {
                "candidate": candidate,
                "validation_roc_auc": result.validation["roc_auc"],
                "run_id": logged.run_id,
                "model_uri": logged.model_uri,
            }
        )
    )


def select(models: list[Path], summaries: list[Path], model: Path, summary: Path) -> str:
    loaded = [json.loads(path.read_text()) for path in summaries]
    winner = training.select_best({s["candidate"]: s["validation_roc_auc"] for s in loaded})
    index = [s["candidate"] for s in loaded].index(winner)
    model.write_bytes(models[index].read_bytes())
    summary.write_text(summaries[index].read_text())
    return winner


def evaluate_and_register(snapshot_dir: Path, model: Path, summary: Path) -> dict:
    """Score the winner once on the test split and register it as challenger."""
    contract = load_contract()
    snapshot = load_snapshot(snapshot_dir, contract)
    pipeline = cloudpickle.loads(model.read_bytes())
    winner = json.loads(summary.read_text())
    test = training.evaluate_on_test(pipeline, snapshot, contract)
    with tempfile.TemporaryDirectory() as report:
        training.shap_summary(pipeline, contract.frame(snapshot.splits["validation"]), Path(report))
        version = tracking.register_challenger(
            tracking.LoggedCandidate(winner["run_id"], winner["model_uri"]), test, Path(report)
        )
    return {"model_version": version, "candidate": winner["candidate"], "test": test}
