"""Ranking and calibration metrics for an imbalanced default label."""

from __future__ import annotations

import numpy as np
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score, roc_curve


def ks_threshold(y, probability) -> tuple[float, float]:
    """The Kolmogorov-Smirnov statistic and the score at which it is reached.

    Applications with a probability at or above that score are declined.
    """
    false_positive, true_positive, thresholds = roc_curve(y, probability, drop_intermediate=False)
    # The first point is the artificial "decline nobody" threshold (infinity).
    gap = (true_positive - false_positive)[1:]
    best = int(np.argmax(gap))
    return float(gap[best]), float(thresholds[1:][best])


def evaluate(y, probability, threshold: float) -> dict[str, float]:
    ks, _ = ks_threshold(y, probability)
    return {
        "roc_auc": float(roc_auc_score(y, probability)),
        "pr_auc": float(average_precision_score(y, probability)),
        "ks": ks,
        "brier": float(brier_score_loss(y, probability)),
        "decline_rate": float(np.mean(np.asarray(probability) >= threshold)),
        "default_rate": float(np.mean(y)),
    }
