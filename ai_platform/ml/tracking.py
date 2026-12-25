"""MLflow logging, registration, and gated champion promotion.

python -m ai_platform.ml.tracking promote [--snapshot-uri URI]
python -m ai_platform.ml.tracking rollback
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import mlflow
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from ai_platform.ml.contract import FeatureContract, load_contract
from ai_platform.ml.data import Snapshot, read_snapshot
from ai_platform.ml.drift import write_reference
from ai_platform.ml.training import Candidate, evaluate_on_test

MODEL_NAME = "credit-underwriting"
CHAMPION = "champion"
CHALLENGER = "challenger"
NOT_FOUND = ("RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE")


@dataclass(frozen=True)
class LoggedCandidate:
    run_id: str
    model_uri: str


def _git_sha() -> str:
    if sha := os.getenv("GIT_SHA"):
        return sha
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def log_candidate(
    candidate: Candidate, snapshot: Snapshot, contract: FeatureContract, experiment: str
) -> LoggedCandidate:
    """One run per candidate with its model, lineage tags and drift reference."""
    mlflow.set_experiment(experiment)
    train = contract.frame(snapshot.splits["train"])
    sample = train.head(5)
    lineage = {
        "snapshot_id": snapshot.snapshot_id,
        "snapshot_sha256": snapshot.sha256,
        "contract_sha256": contract.sha256,
        "git_sha": _git_sha(),
        "image": os.getenv("CREDIT_ML_IMAGE", "local"),
    }
    with mlflow.start_run(run_name=candidate.name) as run:
        mlflow.set_tags({**lineage, "candidate": candidate.name})
        mlflow.log_params(candidate.params)
        mlflow.log_metrics({f"validation_{k}": v for k, v in candidate.validation.items()})
        mlflow.log_metric("decision_threshold", candidate.threshold)
        with tempfile.TemporaryDirectory() as directory:
            write_reference(train, contract, Path(directory))
            mlflow.log_artifacts(directory, "reference")
        model = mlflow.sklearn.log_model(
            candidate.pipeline,
            name="model",
            signature=infer_signature(sample, candidate.pipeline.predict_proba(sample)),
            pyfunc_predict_fn="predict_proba",
            # The custom binner and OptBinning objects are not skops-serialisable; only load
            # models from this registry, which is written by the training pipeline alone.
            serialization_format="cloudpickle",
            metadata={"decision_threshold": candidate.threshold, **lineage},
        )
    return LoggedCandidate(run.info.run_id, model.model_uri)


def register_challenger(logged: LoggedCandidate, test: dict[str, float], report: Path) -> str:
    """Record the test result on the winner's run, register it and point ``challenger`` at it."""
    client = MlflowClient()
    for key, value in test.items():
        client.log_metric(logged.run_id, f"test_{key}", value)
    client.log_artifacts(logged.run_id, str(report), "report")
    version = mlflow.register_model(logged.model_uri, MODEL_NAME).version
    run_tags = client.get_run(logged.run_id).data.tags
    tags = {
        key: run_tags[key] for key in ("snapshot_id", "snapshot_sha256", "git_sha", "candidate")
    }
    tags |= {f"test_{key}": str(value) for key, value in test.items()}
    for key, value in tags.items():
        client.set_model_version_tag(MODEL_NAME, version, key, value)
    client.set_registered_model_alias(MODEL_NAME, CHALLENGER, version)
    return str(version)


@dataclass(frozen=True)
class Gate:
    min_auc: float = 0.65
    max_auc_drop: float = 0.0
    max_brier_increase: float = 0.002

    def failures(self, challenger: dict, champion: dict | None) -> list[str]:
        failures = []
        if challenger["roc_auc"] < self.min_auc:
            failures.append(f"ROC-AUC {challenger['roc_auc']:.4f} below floor {self.min_auc}")
        if champion:
            if challenger["roc_auc"] < champion["roc_auc"] - self.max_auc_drop:
                failures.append(
                    f"ROC-AUC {challenger['roc_auc']:.4f} worse than champion "
                    f"{champion['roc_auc']:.4f}"
                )
            if challenger["brier"] > champion["brier"] + self.max_brier_increase:
                failures.append(
                    f"Brier {challenger['brier']:.4f} worse than champion {champion['brier']:.4f}"
                )
        return failures


def _alias(client: MlflowClient, alias: str):
    try:
        return client.get_model_version_by_alias(MODEL_NAME, alias)
    except MlflowException as error:
        if error.error_code in NOT_FOUND:
            return None
        raise


def _test_metrics(version) -> dict[str, float]:
    return {key: float(version.tags[f"test_{key}"]) for key in ("roc_auc", "brier")}


def _rescore(versions: list, snapshot_uri: str) -> list[dict[str, float]]:
    """Score models on one common test split so they can be compared."""
    contract = load_contract()
    with tempfile.TemporaryDirectory() as workdir:
        snapshot = read_snapshot(snapshot_uri, contract, Path(workdir))
        return [
            evaluate_on_test(
                mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{v.version}"), snapshot, contract
            )
            for v in versions
        ]


def promote(gate: Gate = Gate(), snapshot_uri: str | None = None) -> dict:
    """Move ``champion`` to the challenger if it passes the gate on comparable data."""
    client = MlflowClient()
    challenger = _alias(client, CHALLENGER)
    if challenger is None:
        raise LookupError("there is no challenger to promote")
    champion = _alias(client, CHAMPION)
    if champion and champion.version == challenger.version:
        raise LookupError("the challenger is already champion")
    versions = [v for v in (challenger, champion) if v]
    if snapshot_uri:
        metrics = _rescore(versions, snapshot_uri)
    elif champion and champion.tags["snapshot_sha256"] != challenger.tags["snapshot_sha256"]:
        raise LookupError(
            "champion and challenger were tested on different snapshots; pass --snapshot-uri"
        )
    else:
        metrics = [_test_metrics(v) for v in versions]
    failures = gate.failures(metrics[0], metrics[1] if champion else None)
    result = {
        "promoted": not failures,
        "challenger": str(challenger.version),
        "champion_before": str(champion.version) if champion else None,
        "failures": failures,
    }
    if not failures:
        if champion:
            client.set_model_version_tag(
                MODEL_NAME, challenger.version, "previous_champion", champion.version
            )
        client.set_registered_model_alias(MODEL_NAME, CHAMPION, challenger.version)
    return result


def rollback() -> dict:
    """Point ``champion`` back at the version it replaced."""
    client = MlflowClient()
    champion = _alias(client, CHAMPION)
    previous = champion.tags.get("previous_champion") if champion else None
    if not previous:
        raise LookupError("there is no previous champion to roll back to")
    client.set_registered_model_alias(MODEL_NAME, CHAMPION, previous)
    return {"champion": previous, "rolled_back_from": str(champion.version)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    promotion = commands.add_parser("promote")
    promotion.add_argument("--min-auc", type=float, default=Gate.min_auc)
    promotion.add_argument("--max-auc-drop", type=float, default=Gate.max_auc_drop)
    promotion.add_argument("--max-brier-increase", type=float, default=Gate.max_brier_increase)
    promotion.add_argument("--snapshot-uri", help="re-score both models on this snapshot")
    commands.add_parser("rollback")
    args = parser.parse_args(argv)
    try:
        if args.command == "rollback":
            result = rollback()
        else:
            gate = Gate(args.min_auc, args.max_auc_drop, args.max_brier_increase)
            result = promote(gate, args.snapshot_uri)
    except LookupError as error:
        print(error, file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0 if result.get("promoted", True) else 1


if __name__ == "__main__":
    sys.exit(main())
