"""The KServe transformer: as its own process in front of the real predictor, with PostgreSQL, a
stub feature server and an OTLP collector; its failure handling in process, with stand-ins."""

import asyncio
import time
import uuid

import httpx
import mlflow
import psycopg
import pytest
from kserve import InferenceRESTClient, RESTConfig
from kserve import context as kserve_context
from kserve.errors import InferenceError, InvalidInput, ServerNotReady
from kserve.predictor_config import PredictorConfig
from prometheus_client import REGISTRY

from ai_platform.features import names, online
from ai_platform.ml.contract import load_contract
from ai_platform.ml.tracking import MODEL_NAME
from ai_platform.serving.store import PredictionLog
from ai_platform.serving.transformer import CreditTransformer

PREDICT = "/v1/models/credit-scorer:predict"
APPLICANT = 100_003


def predict(url: str, *applicants: int, **options) -> httpx.Response:
    body = {"instances": [{"sk_id_curr": applicant} for applicant in applicants]}
    return httpx.post(f"{url}{PREDICT}", json=body, timeout=30, **options)


def direct_probability(features: dict) -> float:
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    return float(model.predict_proba(load_contract().frame([features]))[0, 1])


def wait_for(found, seconds: float = 15):
    deadline = time.monotonic() + seconds
    while not (value := found()):
        assert time.monotonic() < deadline
        time.sleep(0.1)
    return value


def logged(app_db, request_id: str):
    """The row is written after the answer is sent."""
    with psycopg.connect(app_db, autocommit=True) as connection:
        query = (
            "SELECT sk_id_curr, probability, decision, model_version, features "
            "FROM ops.prediction_log WHERE request_id = %s"
        )
        return wait_for(lambda: connection.execute(query, (request_id,)).fetchone())


def test_applicants_are_scored_on_the_online_features_and_logged(
    transformer, feature_server, app_db, trained, tracking_uri
):
    new = feature_server.new_applicant
    applicants = [APPLICANT, new]
    response = predict(transformer, *applicants)
    assert response.status_code == 200, response.text
    items = response.json()["predictions"]
    assert [item["sk_id_curr"] for item in items] == applicants
    assert len({item["request_id"] for item in items}) == 2
    for item in items:
        expected = feature_server.expected(item["sk_id_curr"])
        assert item["probability_default"] == pytest.approx(direct_probability(expected))
        assert item["decision"] == (
            "decline" if item["probability_default"] >= trained["threshold"] else "approve"
        )
        assert (item["model_name"], item["model_version"]) == (MODEL_NAME, trained["model_version"])
        row = logged(app_db, item["request_id"])
        assert row[:4] == (
            item["sk_id_curr"],
            item["probability_default"],
            item["decision"],
            trained["model_version"],
        )
        assert row[4] == expected
    assert online.request_body(APPLICANT) in [body for _, body, _ in feature_server.requests]
    # The new applicant has no bureau record or earlier loans: zero counts, unknown ratios.
    assert feature_server.expected(new)["bureau_loan_count"] == 0.0
    assert feature_server.expected(new)["prev_approved_rate"] is None


def test_an_unknown_applicant_fails_the_request(transformer):
    response = predict(transformer, APPLICANT, 1)
    assert response.status_code == 400
    assert response.json()["error"] == (
        "instances[1]: unknown applicant, its application has not reached the feature store"
    )


def test_an_unusable_feature_server_answer_is_a_server_error(transformer, feature_server):
    response = predict(transformer, feature_server.broken_applicant)
    assert response.status_code == 503
    assert "the feature store is unavailable" in response.json()["error"]


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"instances": []},
        {"instances": {"sk_id_curr": 1}},
        {"instances": [{}]},
        {"instances": [{"sk_id_curr": 0}]},
        {"instances": [{"sk_id_curr": "100003"}]},
        {"instances": [{"sk_id_curr": 100003.0}]},
        {"instances": [{"sk_id_curr": True}]},
        {"instances": [{"sk_id_curr": 2**63}]},
        # Feature values from the caller are not accepted.
        {"instances": [{"sk_id_curr": APPLICANT, "ext_source_2": 0.99}]},
        {"instances": [{"sk_id_curr": APPLICANT}], "inputs": []},
        {"instances": [{"sk_id_curr": APPLICANT}] * 101},
    ],
)
def test_only_applicant_ids_are_accepted(transformer, body):
    response = httpx.post(f"{transformer}{PREDICT}", json=body)
    assert response.status_code == 400, response.text
    assert response.json()["error"]


def test_the_transformer_refuses_feature_tensors(transformer):
    tensor = {"name": "ext_source_2", "shape": [1], "datatype": "FP64", "data": [0.9]}
    response = httpx.post(
        f"{transformer}/v2/models/credit-scorer/infer", json={"inputs": [tensor]}
    )
    assert response.status_code == 400, response.text


def test_health_readiness_and_metrics(transformer):
    assert predict(transformer, APPLICANT).status_code == 200
    assert predict(transformer, 1).status_code == 400
    assert httpx.get(f"{transformer}/").status_code == 200
    assert httpx.get(f"{transformer}/v1/models/credit-scorer").json()["ready"] is True
    text = httpx.get(f"{transformer}/metrics").text
    assert 'credit_scorer_requests_total{status="200"}' in text
    assert 'credit_scorer_requests_total{status="400"}' in text
    assert "credit_scorer_predictions_total{decision=" in text
    assert "credit_scorer_request_seconds_bucket" in text
    assert "credit_scorer_prediction_log_failures_total 0.0" in text


def test_one_trace_crosses_both_processes_and_holds_no_personal_data(
    transformer, feature_server, collector
):
    trace_id, caller = uuid.uuid4().hex, "00f067aa0ba902b7"
    applicant = 100_011
    headers = {"traceparent": f"00-{trace_id}-{caller}-01"}
    assert predict(transformer, applicant, headers=headers).status_code == 200
    assert predict(transformer, 987_654_321, headers=headers).status_code == 400

    def spans():
        found = [(s, span) for s, span in collector.spans if span.trace_id.hex() == trace_id]
        return found if len(found) >= 6 else None  # four for the score, two for the refusal

    found = wait_for(spans)
    by_id = {span.span_id.hex(): span for _, span in found}
    services = {(service, span.name) for service, span in found}
    assert services == {
        ("credit-scorer-transformer", "predict"),
        ("credit-scorer-transformer", "feature_fetch"),
        ("credit-scorer-transformer", "predictor.infer"),
        ("credit-scorer", "model.predict"),
    }
    parents = {
        span.name: by_id[span.parent_span_id.hex()].name
        for _, span in found
        if span.parent_span_id.hex() != caller
    }
    assert parents == {
        "feature_fetch": "predict",
        "predictor.infer": "predict",
        "model.predict": "predictor.infer",
    }
    for _, span in found:
        said = f"{list(span.attributes)} {list(span.events)} {span.status.message}"
        assert str(applicant) not in said and "987654321" not in said
    assert any(span.status.message == "InvalidInput" for _, span in found)
    [sent] = [h for _, b, h in feature_server.requests if b == online.request_body(applicant)]
    assert trace_id in {k.lower(): v for k, v in sent.items()}["traceparent"]


# --- failure handling, in process ---------------------------------------------------------------


def scored(probability: float = 0.25, rows: int = 1) -> httpx.Response:
    outputs = [
        {"name": "probability_default", "shape": [rows], "datatype": "FP64"},
        {"name": "decision", "shape": [rows], "datatype": "INT64"},
    ]
    outputs[0]["data"], outputs[1]["data"] = [probability] * rows, [1] * rows
    body = {"id": "1", "model_name": "credit-scorer", "outputs": outputs}
    body["parameters"] = {"model_version": "3"}
    return httpx.Response(200, json=body)


class MemoryLog:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    async def write(self, rows: list[dict]) -> None:
        self.rows += rows


@pytest.fixture
def answer(feature_server):
    """One request through the transformer's handlers, as KServe calls them."""
    previous = kserve_context.get_predictor_config()
    kserve_context.set_predictor_config(PredictorConfig("predictor", "v2"))

    def known(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=feature_server.document(APPLICANT))

    def call(feast=known, scorer=lambda request: scored(), prediction_log=None):
        async def run():
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(feast), base_url="http://feast"
            ) as client:
                model = CreditTransformer(
                    "credit-scorer", load_contract(), client, prediction_log or MemoryLog()
                )
                model._http_client_instance = InferenceRESTClient(
                    RESTConfig(protocol="v2", transport=httpx.MockTransport(scorer))
                )
                response, _ = await model({"instances": [{"sk_id_curr": APPLICANT}]}, headers={})
                await asyncio.gather(*model.writes)
                return response

        return asyncio.run(run())

    yield call
    kserve_context.set_predictor_config(previous)


def counted(metric: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(metric, labels) or 0.0


def test_the_tensors_follow_the_feature_contract(answer):
    sent, log = [], MemoryLog()
    answer(scorer=lambda request: sent.append(request) or scored(), prediction_log=log)
    [request] = sent
    assert request.url.path == "/v2/models/credit-scorer/infer"
    tensors = httpx.Response(200, content=request.content).json()["inputs"]
    contract = load_contract()
    assert [t["name"] for t in tensors] == list(contract.features)
    for tensor in tensors:
        assert tensor["datatype"] == ("FP64" if tensor["name"] in contract.numeric else "BYTES")
    [row] = log.rows
    assert (row["probability_default"], row["decision"], row["model_version"]) == (
        0.25,
        "decline",
        "3",
    )
    assert list(row["features"]) == [name for view in names.VIEWS.values() for name in view]


def test_a_failing_prediction_log_never_breaks_the_answer(answer):
    broken = "host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1"
    before = counted("credit_scorer_prediction_log_failures_total")
    response = answer(prediction_log=PredictionLog(broken, timeout=0.5))
    assert response["predictions"][0]["probability_default"] == 0.25
    assert counted("credit_scorer_prediction_log_failures_total") == before + 1


def timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("slow", request=request)


@pytest.mark.parametrize(
    "feast",
    [
        timeout,
        lambda r: httpx.Response(500),
        lambda r: httpx.Response(200, json={}),
        lambda r: httpx.Response(200, text="<html>"),
    ],
    ids=["timeout", "error status", "unexpected body", "not json"],
)
def test_feature_server_failures_are_unavailable(answer, feast):
    before = counted("credit_scorer_requests_total", status="503")
    with pytest.raises(ServerNotReady):
        answer(feast=feast)
    assert counted("credit_scorer_requests_total", status="503") == before + 1


@pytest.mark.parametrize(
    ("scorer", "error", "status"),
    [
        (timeout, ServerNotReady, "503"),
        (lambda r: httpx.Response(503), ServerNotReady, "503"),
        (lambda r: httpx.Response(400, json={"error": "bad tensor"}), InferenceError, "500"),
        (lambda r: httpx.Response(200, json={}), InferenceError, "500"),
        (lambda r: scored(rows=2), InferenceError, "500"),
    ],
    ids=["timeout", "unavailable", "refused", "unexpected body", "wrong row count"],
)
def test_predictor_failures_are_server_errors(answer, scorer, error, status):
    log = MemoryLog()
    before = counted("credit_scorer_requests_total", status=status)
    with pytest.raises(error):
        answer(scorer=scorer, prediction_log=log)
    assert counted("credit_scorer_requests_total", status=status) == before + 1
    assert log.rows == []  # no decision, nothing to log


def test_an_application_still_missing_is_not_sent_to_the_model(answer, feature_server):
    calls = []
    absent = feature_server.document(1)
    with pytest.raises(InvalidInput, match="unknown applicant"):
        answer(
            feast=lambda r: httpx.Response(200, json=absent),
            scorer=lambda r: calls.append(r) or scored(),
        )
    assert calls == []
