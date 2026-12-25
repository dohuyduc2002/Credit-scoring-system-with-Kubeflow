"""Population stability index between the training reference and recent requests."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from ai_platform.ml.contract import FeatureContract

PSI_THRESHOLD = 0.2
MISSING = "__missing__"
OTHER = "__other__"
_EPSILON = 1e-4


def _shares(values: pd.Series, spec: dict) -> np.ndarray:
    """Share of rows per bin; missing values have their own (last) bin."""
    missing = values.isna().to_numpy()
    if "edges" in spec:
        present = values[~missing].to_numpy(dtype=float)
        counts = np.bincount(
            np.searchsorted(spec["edges"], present, side="right"),
            minlength=len(spec["edges"]) + 1,
        )
    else:
        labels = [*spec["categories"], OTHER]
        present = values[~missing].astype(str)
        present = present.where(present.isin(spec["categories"]), OTHER)
        counts = present.value_counts().reindex(labels, fill_value=0).to_numpy()
    return np.append(counts, missing.sum()) / max(len(values), 1)


def reference_profile(frame: pd.DataFrame, contract: FeatureContract) -> dict:
    profile = {}
    for name in contract.features:
        values = frame[name]
        if name in contract.numeric:
            present = values.dropna().to_numpy(dtype=float)
            quantiles = np.quantile(present, np.linspace(0.1, 0.9, 9)) if len(present) else []
            spec = {"edges": sorted({float(q) for q in quantiles})}
        else:
            spec = {"categories": values.dropna().astype(str).value_counts().index[:30].tolist()}
        spec["shares"] = _shares(values, spec).tolist()
        profile[name] = spec
    return profile


def psi(expected, actual) -> float:
    e = np.clip(np.asarray(expected, dtype=float), _EPSILON, None)
    a = np.clip(np.asarray(actual, dtype=float), _EPSILON, None)
    return float(np.sum((a - e) * np.log(a / e)))


def feature_psi(profile: dict, current: pd.DataFrame) -> dict[str, float]:
    return {
        name: psi(spec["shares"], _shares(current[name], spec)) for name, spec in profile.items()
    }


def write_reference(frame: pd.DataFrame, contract: FeatureContract, directory: Path) -> None:
    """``profile.json`` for PSI and a row sample for the optional Evidently report."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "profile.json").write_text(json.dumps(reference_profile(frame, contract)))
    frame.sample(min(len(frame), 5000), random_state=42).to_parquet(
        directory / "sample.parquet", index=False
    )
