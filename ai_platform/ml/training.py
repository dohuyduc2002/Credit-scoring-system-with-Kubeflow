"""Candidate training, selection and evaluation; runnable without Kubeflow.

python -m ai_platform.ml.training --snapshot-uri /path/to/snapshot

Tests, from the repository root: uv run --project tests/ml --locked pytest tests/ml
"""

from __future__ import annotations

import argparse
import json
import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import optuna
import pandas as pd
from lightgbm import LGBMClassifier
from sklearn.dummy import DummyClassifier
from sklearn.feature_selection import SelectKBest, f_classif
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier

from ai_platform.ml.contract import FeatureContract, load_contract
from ai_platform.ml.data import Snapshot, read_snapshot
from ai_platform.ml.evaluation import evaluate, ks_threshold
from ai_platform.ml.features import WoeBinner

CANDIDATES = ("baseline", "logreg", "xgb", "lgbm")
DEFAULT_TRIALS = 20
SEED = 42

log = logging.getLogger(__name__)


@dataclass
class Candidate:
    name: str
    pipeline: Pipeline
    params: dict[str, Any]
    validation: dict[str, float]

    @property
    def threshold(self) -> float:
        return self.pipeline.decision_threshold_


def _classifier(name: str, trial: optuna.Trial):
    """Class weights are deliberately unused: ROC-AUC ignores them and they distort probabilities."""
    if name == "baseline":
        return DummyClassifier(strategy="prior")
    if name == "logreg":
        alpha = trial.suggest_float("alpha", 0.1, 1000, log=True)  # L2 strength
        return LogisticRegression(alpha=alpha, max_iter=1000)
    common = {
        "n_estimators": trial.suggest_int("n_estimators", 50, 300),
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
        "max_depth": trial.suggest_int("max_depth", 2, 6),
        "subsample": trial.suggest_float("subsample", 0.6, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.6, 1.0),
        "reg_lambda": trial.suggest_float("reg_lambda", 0.1, 10, log=True),
        "random_state": SEED,
        "n_jobs": 2,
    }
    if name == "xgb":
        return XGBClassifier(eval_metric="auc", **common)
    if name == "lgbm":
        leaves = trial.suggest_int("num_leaves", 4, 31)
        return LGBMClassifier(num_leaves=leaves, subsample_freq=1, verbose=-1, **common)
    raise ValueError(f"unknown candidate: {name}")


def train_candidate(
    name: str,
    snapshot: Snapshot,
    contract: FeatureContract,
    trials: int = DEFAULT_TRIALS,
) -> Candidate:
    """Fit binning on train, tune selector and classifier on validation ROC-AUC."""
    train, valid = snapshot.splits["train"], snapshot.splits["validation"]
    y_train = train[contract.target].astype(int).to_numpy()
    y_valid = valid[contract.target].astype(int).to_numpy()
    binner = WoeBinner(categorical=contract.categorical)
    x_train = binner.fit_transform(contract.frame(train), y_train)
    x_valid = binner.transform(contract.frame(valid))
    width = x_train.shape[1]
    fitted: dict[int, tuple[SelectKBest, Any]] = {}

    def objective(trial: optuna.Trial) -> float:
        k = width if name == "baseline" else trial.suggest_int("k", min(5, width), width)
        selector = SelectKBest(f_classif, k=k)
        classifier = _classifier(name, trial)
        classifier.fit(selector.fit_transform(x_train, y_train), y_train)
        fitted[trial.number] = (selector, classifier)
        probability = classifier.predict_proba(selector.transform(x_valid))[:, 1]
        return evaluate(y_valid, probability, 0.5)["roc_auc"]

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
    study.optimize(objective, n_trials=1 if name == "baseline" else trials)

    selector, classifier = fitted[study.best_trial.number]
    pipeline = Pipeline([("binning", binner), ("selector", selector), ("classifier", classifier)])
    probability = pipeline.predict_proba(contract.frame(valid))[:, 1]
    _, pipeline.decision_threshold_ = ks_threshold(y_valid, probability)
    metrics = evaluate(y_valid, probability, pipeline.decision_threshold_)
    log.info("%s: validation ROC-AUC %.4f", name, metrics["roc_auc"])
    return Candidate(name, pipeline, dict(study.best_params), metrics)


def select_best(validation_auc: dict[str, float]) -> str:
    """Highest validation ROC-AUC; ties go to the earlier (simpler) candidate."""
    return max(
        (name for name in CANDIDATES if name in validation_auc), key=validation_auc.__getitem__
    )


def evaluate_on_test(
    pipeline: Pipeline, snapshot: Snapshot, contract: FeatureContract
) -> dict[str, float]:
    test = snapshot.splits["test"]
    probability = pipeline.predict_proba(contract.frame(test))[:, 1]
    return evaluate(test[contract.target].astype(int), probability, pipeline.decision_threshold_)


def shap_summary(
    pipeline: Pipeline, frame: pd.DataFrame, directory: Path, max_rows: int = 500
) -> dict[str, float]:
    """Write ``shap_summary.png``/``.json`` and return mean absolute SHAP value per feature."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import shap

    binner, selector, classifier = (step for _, step in pipeline.steps)
    names = np.asarray(binner.get_feature_names_out())[selector.get_support()]
    sample = frame.sample(min(len(frame), max_rows), random_state=SEED)
    values = pd.DataFrame(selector.transform(binner.transform(sample)), columns=names)
    if isinstance(classifier, DummyClassifier):
        explained = np.zeros(values.shape)
    elif isinstance(classifier, LogisticRegression):
        explained = shap.LinearExplainer(classifier, values).shap_values(values)
    else:
        explained = shap.TreeExplainer(classifier).shap_values(values)
    explained = np.asarray(explained)
    if explained.ndim == 3:  # one matrix per class: keep the default class
        explained = explained[..., -1]
    importance = dict(
        sorted(
            zip(names, np.abs(explained).mean(axis=0).tolist(), strict=True), key=lambda i: -i[1]
        )
    )
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "shap_summary.json").write_text(json.dumps(importance, indent=2))
    shap.summary_plot(explained, values, show=False)
    plt.savefig(directory / "shap_summary.png", bbox_inches="tight", dpi=100)
    plt.close("all")
    return importance


def run(snapshot_uri: str, trials: int, experiment: str) -> dict[str, Any]:
    """Train all candidates, register the validation winner as ``challenger``."""
    from ai_platform.ml import tracking

    contract = load_contract()
    with tempfile.TemporaryDirectory() as workdir:
        snapshot = read_snapshot(snapshot_uri, contract, Path(workdir))
        candidates, logged = {}, {}
        for name in CANDIDATES:
            candidates[name] = train_candidate(name, snapshot, contract, trials)
            logged[name] = tracking.log_candidate(candidates[name], snapshot, contract, experiment)
        winner = select_best({n: c.validation["roc_auc"] for n, c in candidates.items()})
        test = evaluate_on_test(candidates[winner].pipeline, snapshot, contract)
        report = Path(workdir) / "report"
        shap_summary(
            candidates[winner].pipeline, contract.frame(snapshot.splits["validation"]), report
        )
        version = tracking.register_challenger(logged[winner], test, report)
    return {
        "winner": winner,
        "model_version": version,
        "snapshot_id": snapshot.snapshot_id,
        "validation": {n: c.validation for n, c in candidates.items()},
        "test": test,
        "threshold": candidates[winner].threshold,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-uri", required=True, help="directory, file:// or s3:// URI")
    parser.add_argument("--trials", type=int, default=DEFAULT_TRIALS)
    parser.add_argument("--experiment", default="credit-underwriting")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    print(json.dumps(run(args.snapshot_uri, args.trials, args.experiment)))


if __name__ == "__main__":
    main()
