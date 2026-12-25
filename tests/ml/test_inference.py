"""Credit API against the real predictor process, PostgreSQL and a stub feature server."""

import asyncio
import json

import httpx
import mlflow
import psycopg
import pytest
from fastapi.testclient import TestClient

from ai_platform.features.names import BUREAU_FEATURES
from ai_platform.inference.app import create_app
from ai_platform.inference.config import Settings
from ai_platform.inference.features import FeatureClient, FeatureStoreUnavailable
from ai_platform.inference.scorer import Scorer, ScorerError, ScorerUnavailable
from ai_platform.ml.contract import load_contract
from ai_platform.ml.tracking import MODEL_NAME

APPLICANT = 100_003
REQUIRED = {c.name: 0.0 for c in load_contract().columns if not c.nullable and c.role == "numeric"}


def settings(app_db, url, **overrides) -> Settings:
    return Settings(app_db_dsn=app_db, scorer_url=url, otlp_endpoint=None, **overrides)


@pytest.fixture
def api(app_db, predictor, feature_server):
    config = settings(app_db, predictor, feature_url=feature_server)
    with TestClient(create_app(config)) as client:
        yield client


def direct_probability(features: dict) -> float:
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    return float(model.predict_proba(load_contract().frame([features]))[0, 1])


def logged(app_db, request_id: str):
    with psycopg.connect(app_db) as connection:
        return connection.execute(
            "SELECT sk_id_curr, probability, decision, model_version, features "
            "FROM ops.prediction_log WHERE request_id = %s",
            (request_id,),
        ).fetchone()


def test_by_id_matches_the_model_and_is_logged(api, app_db, trained, tracking_uri):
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
    row = logged(app_db, item["request_id"])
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
    assert api.get("/readyz").json() == {"features": "ok", "scorer": "ok"}
    text = api.get("/metrics").text
    assert 'credit_api_requests_total{method="POST",route="/v1/predictions",status="200"}' in text
    assert "credit_api_predictions_total{decision=" in text


def test_dependencies_down(predictor):
    broken = "host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1"
    nowhere = "http://127.0.0.1:1"
    config = settings(broken, nowhere, feature_url=nowhere, db_timeout=0.5, scorer_retries=1)
    with TestClient(create_app(config)) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/readyz").status_code == 503
        assert client.get(f"/v1/features/{APPLICANT}").status_code == 503
        assert client.post("/v1/predictions", json={"instances": [REQUIRED]}).status_code == 503


def test_a_failing_prediction_log_never_breaks_the_response(predictor, feature_server):
    broken = "host=127.0.0.1 port=1 dbname=x user=x connect_timeout=1"
    config = settings(broken, predictor, feature_url=feature_server, db_timeout=0.5)
    with TestClient(create_app(config)) as client:
        assert client.get("/readyz").status_code == 200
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


BATCH = "2025-03-01T12:00:00.5Z"
NEVER = "1970-01-01T00:00:00Z"


def fetch(handler):
    async def run():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, base_url="http://feast") as client:
            return await FeatureClient(client, load_contract()).get(APPLICANT)

    return asyncio.run(run())


def lookup(batch_at: str, stream_at: str):
    """FeatureClient against a server holding a batch row and a stream row at these times."""
    contract = load_contract()
    columns = {contract.key: (APPLICANT, NEVER)}
    for name in contract.features:
        value = 1.0 if name in contract.numeric else "b"
        columns[f"applicant_credit__{name}"] = (value, batch_at)
    for name in BUREAU_FEATURES:
        value = None if name == "bureau_days_credit_max" else 2.0
        columns[f"applicant_bureau_realtime__{name}"] = (value, stream_at)
    results = [{"values": [v], "event_timestamps": [t]} for v, t in columns.values()]
    body = {"metadata": {"feature_names": list(columns)}, "results": results}
    return fetch(lambda request: httpx.Response(200, json=body))


@pytest.mark.parametrize(
    ("stream_at", "source"),
    [
        ("2025-03-01T12:00:00.500001Z", "stream"),
        (BATCH, "batch"),
        ("2025-02-28T00:00:00Z", "batch"),
        (NEVER, "batch"),
    ],
)
def test_bureau_features_come_from_the_stream_only_when_it_is_newer(stream_at, source):
    found = lookup(BATCH, stream_at)
    assert found.bureau_source == source
    assert found.event_timestamp.isoformat() == "2025-03-01T12:00:00.500000+00:00"
    assert found.values["bureau_debt_sum"] == (2.0 if source == "stream" else 1.0)
    # The six values are one state: a null from the stream replaces the batch value too.
    assert found.values["bureau_days_credit_max"] == (None if source == "stream" else 1.0)
    assert found.values["amt_credit"] == 1.0


def test_an_applicant_without_a_batch_row_is_unknown_even_with_stream_values():
    assert lookup(NEVER, BATCH) is None


def timeout(request):
    raise httpx.ReadTimeout("slow")


@pytest.mark.parametrize(
    "handler",
    [timeout, lambda r: httpx.Response(500), lambda r: httpx.Response(200, json={})],
    ids=["timeout", "error status", "unexpected body"],
)
def test_feature_server_failures_are_reported_as_unavailable(handler):
    with pytest.raises(FeatureStoreUnavailable):
        fetch(handler)
