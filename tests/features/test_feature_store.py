"""Feast against real ClickHouse, Redis and PostgreSQL."""

from datetime import UTC, datetime, timedelta

import httpx
import pandas as pd
import psycopg
import pytest
from fastapi.testclient import TestClient

from ai_platform.features import __main__ as cli
from ai_platform.features import names
from ai_platform.features.config import feature_store, redis_connection_string
from ai_platform.inference.app import create_app
from ai_platform.inference.config import Settings
from ai_platform.ml.contract import load_contract

CONTRACT = load_contract()
NOW = datetime(2026, 6, 1, 8, 0, tzinfo=UTC)


@pytest.fixture
def api(stack):
    settings = Settings(
        feature_url=stack.read_url,
        scorer_url="http://127.0.0.1:1",
        otlp_endpoint=None,
        feature_timeout=20,
    )
    with TestClient(create_app(settings)) as client:
        yield client


def gold(stack, applicant: int) -> dict:
    return {name: stack.rows[applicant][name] for name in CONTRACT.features}


def looked_up(api, applicant: int) -> dict:
    response = api.get(f"/v1/features/{applicant}")
    assert response.status_code == 200, response.text
    return response.json()


def test_online_values_equal_gold_for_every_feature_including_nulls(stack, api):
    assert len(CONTRACT.features) == 43
    for applicant in stack.rows:
        found = looked_up(api, applicant)
        assert found["features"] == gold(stack, applicant), applicant
        assert found["bureau_source"] == "batch"
        assert (
            datetime.fromisoformat(found["event_timestamp"])
            == (stack.rows[applicant]["event_timestamp"])
        )
    # The second applicant has no optional history at all.
    nullable = [c.name for c in CONTRACT.columns if c.name in CONTRACT.features and c.nullable]
    assert nullable and all(looked_up(api, 2)["features"][name] is None for name in nullable)


def test_historical_retrieval_equals_gold_at_the_application_time(stack):
    rows = list(stack.rows.values())
    early = rows[0]["event_timestamp"] - timedelta(seconds=1)
    entities = pd.DataFrame(
        {
            "sk_id_curr": [r["sk_id_curr"] for r in rows] + [rows[0]["sk_id_curr"], 999],
            "event_timestamp": [r["event_timestamp"] for r in rows] + [early, NOW],
        }
    )
    frame = (
        feature_store()
        .get_historical_features(
            entity_df=entities,
            features=[f"{names.BATCH_VIEW}:{name}" for name in CONTRACT.features],
        )
        .to_df()
    )
    assert len(frame) == len(entities)
    frame = frame.astype(object).where(frame.notna(), None)
    found = {
        (r["sk_id_curr"], r["event_timestamp"].to_pydatetime()): r for r in frame.to_dict("records")
    }
    for row in rows:
        record = found[row["sk_id_curr"], row["event_timestamp"]]
        assert {name: record[name] for name in CONTRACT.features} == gold(stack, row["sk_id_curr"])
    # Before the application, and for an unknown applicant: null, never 0 or ''.
    for key in ((rows[0]["sk_id_curr"], early), (999, NOW)):
        assert all(found[key][name] is None for name in CONTRACT.features), key


def test_materialize_is_repeatable_and_picks_up_corrections(stack, api):
    original = list(stack.rows.values())
    cli.main(["materialize"])
    assert looked_up(api, 3)["features"] == gold(stack, 3)
    # dbt corrects values without moving the application timestamp.
    corrected = dict(stack.rows[3], amt_credit=123.0, occupation_type=None, ext_source_1=0.5)
    try:
        stack.replace_gold([corrected if r["sk_id_curr"] == 3 else r for r in original])
        cli.main(["materialize"])
        found = looked_up(api, 3)["features"]
        assert found == {name: corrected[name] for name in CONTRACT.features}
    finally:
        stack.replace_gold(original)
        cli.main(["materialize"])
    assert looked_up(api, 3)["features"] == gold(stack, 3)


def test_stream_values_replace_the_bureau_features_only_when_newer(stack, api):
    applicant = 4
    applied = stack.rows[applicant]["event_timestamp"]
    assert looked_up(api, applicant)["bureau_source"] == "batch"  # nothing pushed yet

    stack.push(applicant, applied - timedelta(days=1), bureau_debt_sum=5.0)
    found = looked_up(api, applicant)
    assert (found["bureau_source"], found["features"]) == ("batch", gold(stack, applicant))

    newer = dict.fromkeys(names.BUREAU_FEATURES, 7.0) | {"bureau_days_credit_max": None}
    stack.push(applicant, NOW, **newer)
    found = looked_up(api, applicant)
    assert found["bureau_source"] == "stream"
    assert found["features"] == gold(stack, applicant) | newer
    assert datetime.fromisoformat(found["event_timestamp"]) == applied

    # Late and repeated messages are dropped; one microsecond later is applied.
    stack.push(applicant, NOW - timedelta(seconds=1), bureau_debt_sum=1.0)
    stack.push(applicant, NOW, bureau_debt_sum=2.0)
    assert looked_up(api, applicant)["features"]["bureau_debt_sum"] == 7.0
    stack.push(applicant, NOW + timedelta(microseconds=1), bureau_debt_sum=3.0)
    assert looked_up(api, applicant)["features"]["bureau_debt_sum"] == 3.0

    # The batch load leaves pushed values alone.
    cli.main(["materialize"])
    found = looked_up(api, applicant)
    assert (found["bureau_source"], found["features"]["bureau_debt_sum"]) == ("stream", 3.0)


def test_a_push_never_changes_batch_features_or_creates_applicants(stack, api):
    stack.push(10_000, NOW)
    assert api.get("/v1/features/10000").status_code == 404
    assert api.post("/v1/predictions/by-id", json={"sk_id_curr": 10_000}).status_code == 404
    batch = stack.read(5)["applicant_credit__bureau_debt_sum"]["values"]
    stack.push(5, NOW, bureau_debt_sum=-1.0)
    assert stack.read(5)["applicant_credit__bureau_debt_sum"]["values"] == batch


@pytest.mark.parametrize(
    ("role", "method", "path"),
    [
        ("read_url", "POST", "/push"),
        ("read_url", "POST", "/write-to-online-store"),
        ("read_url", "POST", "/materialize"),
        ("push_url", "POST", "/get-online-features"),
        ("push_url", "POST", "/materialize"),
        ("read_url", "GET", "/docs"),
    ],
)
def test_each_server_role_exposes_only_its_routes(stack, role, method, path):
    url = getattr(stack, role) + path
    assert httpx.request(method, url, json={}, trust_env=False).status_code == 404


def test_the_registry_lives_in_the_feast_schema(stack):
    with psycopg.connect(Settings().app_db_dsn) as connection:
        schemas = connection.execute(
            "SELECT DISTINCT table_schema FROM information_schema.tables "
            "WHERE table_name IN ('feature_views', 'entities', 'feature_services')"
        ).fetchall()
    assert schemas == [("feast",)]
    assert {view.name for view in feature_store().list_feature_views()} == {
        names.BATCH_VIEW,
        names.STREAM_VIEW,
    }


def test_redis_url_is_translated_for_feast():
    assert redis_connection_string("redis://:s%40cret@feast-redis:6379/0") == (
        "feast-redis:6379,db=0,socket_timeout=2,socket_connect_timeout=2,password=s@cret"
    )
    with pytest.raises(ValueError):
        redis_connection_string("feast-redis:6379")
    with pytest.raises(ValueError):
        redis_connection_string("redis://:a%2Cb@feast-redis:6379")
