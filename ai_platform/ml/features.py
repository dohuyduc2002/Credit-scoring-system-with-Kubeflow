"""Weight-of-evidence binning with missing-rate and information-value filtering.

The fitted transformer is the first step of the logged model, so serving needs this module.
"""

from __future__ import annotations

import pandas as pd
from optbinning import BinningProcess
from sklearn.base import BaseEstimator, TransformerMixin


class WoeBinner(TransformerMixin, BaseEstimator):
    """Keep informative columns and replace each value with its bin's weight of evidence.

    Missing values get the weight of evidence observed for missing values in training; a
    category never seen in training gets 0, i.e. it neither raises nor lowers the score.
    """

    def __init__(
        self,
        categorical: tuple[str, ...] = (),
        iv_min: float = 0.01,
        iv_max: float = 2.0,
        max_missing: float = 0.8,
    ) -> None:
        self.categorical = categorical
        self.iv_min = iv_min
        self.iv_max = iv_max
        self.max_missing = max_missing

    def fit(self, X: pd.DataFrame, y) -> WoeBinner:
        self.columns_ = [
            name
            for name in X.columns
            if X[name].isna().mean() <= self.max_missing and X[name].nunique() > 1
        ]
        self.process_ = BinningProcess(
            variable_names=self.columns_,
            categorical_variables=[c for c in self.columns_ if c in self.categorical],
            selection_criteria={"iv": {"min": self.iv_min, "max": self.iv_max}},
        )
        self.process_.fit(X[self.columns_], y)
        self.selected_ = [str(name) for name in self.process_.get_support(names=True)]
        if not self.selected_:
            raise ValueError("no feature passed the missing-rate and information-value filters")
        return self

    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        return self.process_.transform(X[self.columns_], metric="woe", metric_missing="empirical")

    def get_feature_names_out(self, input_features=None) -> list[str]:
        return list(self.selected_)

    def information_values(self) -> dict[str, float]:
        summary = self.process_.summary()
        return {str(row["name"]): float(row["iv"]) for _, row in summary.iterrows()}
