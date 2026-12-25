"""Credit API against the real predictor process and PostgreSQL."""

import asyncio
import json

import httpx
import mlflow
import psycopg
import pytest
from fastapi.testclient import TestClient

from ai_platform.inference.app import create_app
from ai_platform.inference.config import Settings
from ai_platform.inference.scorer import Scorer, ScorerError, ScorerUnavailable
from ai_platform.ml.contract import load_contract
from ai_platform.ml.tracking import MODEL_NAME

APPLICANT = 100_003
REQUIRED = {c.name: 0.0 for c in load_contract().columns if not c.nullable and c.role == "numeric"}


def settings(warehouse, url, **overrides) -> Settings:
    return Settings(warehouse_dsn=warehouse, scorer_url=url, otlp_endpoint=None, **overrides)


@pytest.fixture
def api(warehouse, predictor):
    with TestClient(create_app(settings(warehouse, predictor))) as client:
        yield client


def direct_probability(features: dict) -> float:
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    return float(model.predict_proba(load_contract().frame([features]))[0, 1])


def logged(warehouse, request_id: str):
    with psycopg.connect(warehouse) as connection:
        return connection.execute(
            "SELECT sk_id_curr, probability, decision, model_version, features "
            "FROM ops.prediction_log WHERE request_id = %s",
            (request_id,),
        ).fetchone()


def test_by_id_matches_the_model_and_is_logged(api, warehouse, trained, tracking_uri):
    features = api.get(f"/v1/features/{APPLICANT}").json()["features"]
    assert list(features) == list(load_contract().features)
    response = api.post("/v1/predictions/by-id", json={"sk_id_curr": APPLICANT})
    assert response.status_code == 200, response.text
    item = response.json()["predictions"][0]
    assert item["probability_default"] == pytest.approx(direct_probability(features))
    assert item["decision"] == (
        "decline" if item["probability_default"] >= trained["threshold"] else "approve"
    )
    assert (item["model_name"], item["model_version"]) == (MODEL_NAME, trained["model_version"])
    row = logged(warehouse, item["request_id"])
    assert row[:4] == (APPLICANT, item["probability_default"], item["decision"], "1")
    assert row[4] == features


def test_batch_with_nulls_and_unseen_values(api, tracking_uri):
    instances = [
        REQUIRED,
        REQUIRED | {"sk_id_curr": 5, "name_income_type": "never-seen", "ext_source_2": None},
    ]
    response = api.post("/v1/predictions", json={"instances": instances})
    assert response.status_code == 200, response.text
    items = response.json()["predictions"]
    assert [i["sk_id_curr"] for i in items] == [None, 5]
    blank = dict.fromkeys(load_contract().features)
    for item, instance in zip(items, instances, strict=True):
        features = blank | {k: v for k, v in instance.items() if k != "sk_id_curr"}
        assert item["probability_default"] == pytest.approx(direct_probability(features))


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"instances": []},
        {"instances": [{}]},  # non-nullable features are required
        {"instances": [REQUIRED | {"unknown": 1}]},
        {"instances": [REQUIRED | {"amt_credit": "100"}]},
        {"instances": [REQUIRED | {"code_gender": 1}]},
        {"instances": [REQUIRED | {"sk_id_curr": -1}]},
        {"instances": [REQUIRED] * 101},
    ],
)
def test_invalid_requests_are_rejected(api, body):
    assert api.post("/v1/predictions", json=body).status_code == 422


def test_non_finite_numbers_are_rejected_without_echoing_them(api):
    body = json.dumps({"instances": [REQUIRED | {"amt_credit": float("nan")}]})
    response = api.post(
        "/v1/predictions", content=body, headers={"content-type": "application/json"}
    )
    assert response.status_code == 422 and "nan" not in response.text.lower()


def test_unknown_applicant(api):
    assert api.post("/v1/predictions/by-id", json={"sk_id_curr": 1}).status_code == 404
    assert api.get("/v1/features/1").status_code == 404
    assert api.get("/v1/features/abc").status_code == 422


def test_health_readiness_and_metrics(api):
    api.post("/v1/predictions", json={"instances": [REQUIRED]})
    assert api.get("/healthz").status_code == 200
    assert api.get("/readyz").json() == {"database": "ok", "scorer": "ok"}
    text = api.get("/metrics").text
    assert 'credit_api_requests_total{method="POST",route="/v1/predictions",status="200"}' in text
    assert "credit_api_predictions_total{decision=" in text


def test_dependencies_down(predictor):
    broken = "host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1"
    config = settings(broken, "http://127.0.0.1:1", db_timeout=0.5, scorer_retries=1)
    with TestClient(create_app(config)) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/readyz").status_code == 503
        assert client.get(f"/v1/features/{APPLICANT}").status_code == 503
        assert client.post("/v1/predictions", json={"instances": [REQUIRED]}).status_code == 503


def test_a_failing_prediction_log_never_breaks_the_response(predictor):
    broken = "host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1"
    with TestClient(create_app(settings(broken, predictor, db_timeout=0.5))) as client:
        assert client.post("/v1/predictions", json={"instances": [REQUIRED]}).status_code == 200
        assert "credit_api_prediction_log_failures_total 1.0" in client.get("/metrics").text


def score_with(handler, retries=2):
    async def run():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, base_url="http://scorer") as client:
            scorer = Scorer(client, "credit-scorer", load_contract(), retries, backoff=0)
            return await scorer.score([{}])

    return asyncio.run(run())


OK = {
    "model_version": "3",
    "outputs": [
        {"name": "probability_default", "data": [0.25]},
        {"name": "decision", "data": [1]},
    ],
}


def test_transient_scorer_failures_are_retried_a_bounded_number_of_times():
    calls = []

    def flaky(request):
        calls.append(request)
        if len(calls) == 1:
            raise httpx.ConnectTimeout("slow")
        return httpx.Response(503) if len(calls) == 2 else httpx.Response(200, json=OK)

    assert score_with(flaky)[0].probability == 0.25 and len(calls) == 3
    calls.clear()
    with pytest.raises(ScorerUnavailable):
        score_with(lambda r: calls.append(r) or httpx.Response(503))
    assert len(calls) == 3


@pytest.mark.parametrize("response", [httpx.Response(400), httpx.Response(200, json={})])
def test_unusable_scorer_answers_are_not_retried(response):
    calls = []
    with pytest.raises(ScorerError):
        score_with(lambda r: calls.append(r) or response)
    assert len(calls) == 1
