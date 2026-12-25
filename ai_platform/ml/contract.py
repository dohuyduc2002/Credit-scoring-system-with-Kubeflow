"""The feature contract of ``gold.feat_applicant_credit``, shared by training, serving and the API."""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

DEFAULT_PATH = (
    Path(__file__).resolve().parents[2] / "data_platform/contracts/gold_feat_applicant_credit.yml"
)


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool
    role: str


@dataclass(frozen=True)
class FeatureContract:
    table: str
    columns: tuple[Column, ...]
    sha256: str

    def _names(self, role: str) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.role == role)

    @property
    def key(self) -> str:
        return self._names("key")[0]

    @property
    def target(self) -> str:
        return self._names("target")[0]

    @property
    def numeric(self) -> tuple[str, ...]:
        return self._names("numeric")

    @property
    def categorical(self) -> tuple[str, ...]:
        return self._names("categorical")

    @property
    def features(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.role in ("numeric", "categorical"))

    def frame(self, rows: pd.DataFrame | Iterable[Mapping[str, Any]]) -> pd.DataFrame:
        """Model input: features in contract order, float64 numerics, ``None`` for missing text."""
        data = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(list(rows))
        missing = [name for name in self.features if name not in data.columns]
        if missing:
            raise ValueError(f"missing feature columns: {missing}")
        out: dict[str, Any] = {}
        for name in self.features:
            if name in self.numeric:
                out[name] = pd.to_numeric(data[name]).astype(np.float64)
            else:
                column = data[name].astype(object)
                out[name] = column.where(column.notna(), None)
        return pd.DataFrame(out, index=data.index)


@cache
def _read(path: Path) -> FeatureContract:
    raw = path.read_bytes()
    document = yaml.safe_load(raw)
    columns = tuple(Column(**column) for column in document["columns"])
    return FeatureContract(document["table"], columns, hashlib.sha256(raw).hexdigest())


def load_contract(path: str | Path | None = None) -> FeatureContract:
    return _read(Path(path or os.getenv("FEATURE_CONTRACT_PATH") or DEFAULT_PATH))
