import numpy as np
import pandas as pd
import pytest

from ai_platform.ml.contract import load_contract
from ai_platform.ml.features import WoeBinner


@pytest.fixture(scope="module")
def data():
    rng = np.random.default_rng(0)
    n = 3000
    frame = pd.DataFrame(
        {
            "signal": rng.normal(size=n),
            "noise": rng.normal(size=n),
            "constant": np.ones(n),
            "sparse": np.where(rng.uniform(size=n) < 0.9, np.nan, rng.normal(size=n)),
            "city": rng.choice(["a", "b", "c"], n).astype(object),
        }
    )
    y = (frame.signal + (frame.city == "a") + rng.normal(size=n) > 2).astype(int)
    return frame, y


def test_uninformative_sparse_and_constant_columns_are_dropped(data):
    binner = WoeBinner(categorical=("city",), iv_min=0.05, iv_max=10).fit(*data)
    assert set(binner.get_feature_names_out()) == {"signal", "city"}


def test_leakage_guard_drops_implausibly_strong_columns(data):
    frame, y = data
    leaked = frame.assign(leak=y + np.random.default_rng(1).normal(0, 0.01, len(y)))
    binner = WoeBinner(categorical=("city",), iv_max=2.0).fit(leaked, y)
    assert "leak" not in binner.get_feature_names_out()


def test_nulls_and_unseen_categories_transform_to_finite_values(data):
    binner = WoeBinner(categorical=("city",), iv_min=0.05, iv_max=10).fit(*data)
    rows = pd.DataFrame(
        {
            "signal": [np.nan, 1e12, 0.0],
            "noise": [np.nan] * 3,
            "constant": [np.nan] * 3,
            "sparse": [np.nan] * 3,
            "city": [None, "never-seen", "a"],
        }
    )
    out = binner.transform(rows)
    assert np.isfinite(out.to_numpy()).all()
    assert out.loc[1, "city"] == 0.0  # unseen category is neutral
    assert out.loc[2, "city"] != 0.0


def test_contract_frame_orders_and_types_features():
    contract = load_contract()
    row = {name: None for name in reversed(contract.features)}
    frame = contract.frame([row | {"amt_credit": 5, "sk_id_curr": 1}])
    assert tuple(frame.columns) == contract.features
    assert frame["amt_credit"].dtype == np.float64 and frame["code_gender"][0] is None
    with pytest.raises(ValueError, match="amt_credit"):
        contract.frame([{k: v for k, v in row.items() if k != "amt_credit"}])
