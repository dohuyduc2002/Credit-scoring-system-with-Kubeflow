"""The predictor process, over HTTP."""

import httpx
import mlflow
import numpy as np
import pytest

from ai_platform.ml.contract import load_contract
from ai_platform.ml.tracking import MODEL_NAME


def tensors(rows: list[dict]) -> list[dict]:
    contract = load_contract()
    return [
        {
            "name": name,
            "shape": [len(rows)],
            "datatype": "FP64" if name in contract.numeric else "BYTES",
            "data": [row.get(name) for row in rows],
        }
        for name in contract.features
    ]


def infer(url: str, inputs) -> httpx.Response:
    return httpx.post(f"{url}/v2/models/credit-scorer/infer", json={"inputs": inputs})


ROWS = [
    {"ext_source_2": 0.05, "ext_source_3": 0.05, "name_income_type": "gamma"},
    {"ext_source_2": 0.95, "ext_source_3": 0.95, "name_income_type": "alpha"},
    {},  # every feature missing
    {"name_income_type": "never-seen", "amt_credit": 1e15},
]


def test_scores_match_the_registered_model(predictor, trained, tracking_uri):
    response = infer(predictor, tensors(ROWS))
    assert response.status_code == 200, response.text
    body = response.json()
    outputs = {o["name"]: o for o in body["outputs"]}
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    contract = load_contract()
    expected = model.predict_proba(
        contract.frame([dict.fromkeys(contract.features) | row for row in ROWS])
    )[:, 1]
    assert outputs["probability_default"]["datatype"] == "FP64"
    np.testing.assert_allclose(outputs["probability_default"]["data"], expected)
    assert outputs["decision"]["datatype"] == "INT64"
    assert outputs["decision"]["data"] == (expected >= trained["threshold"]).astype(int).tolist()
    assert expected[0] > expected[1] and outputs["decision"]["data"][:2] == [1, 0]
    assert body["model_version"] == trained["model_version"]


def _drop(inputs):
    return inputs[1:]


def _rename(inputs):
    inputs[0]["name"] = "surprise"
    return inputs


def _string_in_numeric(inputs):
    inputs[0]["data"] = ["12"]
    return inputs


def _wrong_datatype(inputs):
    inputs[-1]["datatype"] = "FP64"
    return inputs


def _ragged(inputs):
    inputs[0]["shape"] = [2]
    inputs[0]["data"] = [1.0, 2.0]
    return inputs


def _empty(inputs):
    return [t | {"shape": [0], "data": []} for t in inputs]


@pytest.mark.parametrize(
    "damage", [_drop, _rename, _string_in_numeric, _wrong_datatype, _ragged, _empty]
)
def test_bad_input_is_a_client_error(predictor, damage):
    response = infer(predictor, damage(tensors([{}])))
    assert response.status_code == 400, response.text
    assert response.json()["error"]


def test_v1_protocol_is_refused(predictor):
    response = httpx.post(f"{predictor}/v1/models/credit-scorer:predict", json={"instances": []})
    assert response.status_code == 400
