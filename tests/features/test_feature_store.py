"""Feast against real ClickHouse, Redis and PostgreSQL.

The stream's part is played by pushes: of gold's values, and for one test by the feature writer
itself from source rows.
"""

import os
import threading
from datetime import UTC, datetime, timedelta

import httpx
import pandas as pd
import psycopg
import pytest

from ai_platform.features import __main__ as cli
from ai_platform.features import names
from ai_platform.features.config import feature_store, redis_connection_string
from ai_platform.ml.contract import load_contract
from data_platform.db import clickhouse
from data_platform.streaming import core
from data_platform.streaming.codec import Registry
from data_platform.streaming.writer import APPLICATION, BUREAU, FeastPush, Writer, apply_ddl
from tests.streaming.registry import serve

CONTRACT = load_contract()
NOW = datetime(2026, 6, 1, 8, 0, tzinfo=UTC)
PUSHED = {
    names.APPLICATION_PUSH_SOURCE: names.APPLICATION_FEATURES,
    names.BUREAU_PUSH_SOURCE: names.BUREAU_FEATURES,
}
# What the reader gives for a view without a row: the contract's counts and sums are zero.
ZERO = {c.name for c in CONTRACT.columns if c.name in CONTRACT.features and not c.nullable}


def gold(stack, applicant: int) -> dict:
    return {name: stack.rows[applicant][name] for name in CONTRACT.features}


def absent(features: tuple[str, ...]) -> dict:
    return {name: 0.0 if name in ZERO else None for name in features}


def row(applicant: int, at: datetime, features: dict) -> dict:
    return {"sk_id_curr": applicant, "event_timestamp": at} | features


def stream(stack, applicant: int, *sources: str, at: datetime = NOW) -> None:
    """Deliver an applicant's gold values as the stream would."""
    for source in sources or PUSHED:
        features = {name: stack.rows[applicant][name] for name in PUSHED[source]}
        stack.push(source, [row(applicant, at, features)])


def test_online_values_equal_gold_for_every_feature_including_nulls(stack):
    assert len(CONTRACT.features) == 43
    assert sorted(n for view in names.VIEWS.values() for n in view) == sorted(CONTRACT.features)
    for applicant in range(1, 21):
        stream(stack, applicant)
        found = stack.online(applicant)
        assert found.values == gold(stack, applicant), applicant
        assert found.event_timestamp == NOW
    # The second applicant has no optional history, and an application that states one amount.
    nullable = [c.name for c in CONTRACT.columns if c.name in CONTRACT.features and c.nullable]
    values = stack.online(2).values
    assert [name for name in nullable if values[name] is not None] == ["amt_credit"]


def test_an_applicant_is_unknown_until_the_stream_delivers_the_application(stack):
    applicant = 21
    # The history is materialized, but that alone says nothing about an application.
    assert stack.columns(applicant)["applicant_history__prev_application_count"]["values"] == [
        stack.rows[applicant]["prev_application_count"]
    ]
    assert stack.online(applicant) is None
    stream(stack, applicant, names.BUREAU_PUSH_SOURCE)
    assert stack.online(applicant) is None
    stream(stack, applicant, names.APPLICATION_PUSH_SOURCE)
    assert stack.online(applicant).values == gold(stack, applicant)


def test_missing_views_are_zero_for_counts_and_null_otherwise(stack):
    # In gold but without a bureau record: the stream never sends one.
    stream(stack, 22, names.APPLICATION_PUSH_SOURCE)
    assert stack.online(22).values == gold(stack, 22) | absent(names.BUREAU_FEATURES)
    # A new applicant, not yet in gold either.
    features = {name: stack.rows[1][name] for name in names.APPLICATION_FEATURES}
    stack.push(names.APPLICATION_PUSH_SOURCE, [row(5_000, NOW, features)])
    expected = features | absent(names.BUREAU_FEATURES) | absent(names.HISTORY_FEATURES)
    assert stack.online(5_000).values == expected
    assert expected["bureau_loan_count"] == expected["prev_application_count"] == 0.0
    assert expected["prev_approved_rate"] is None


@pytest.mark.parametrize("view", names.VIEWS)
def test_historical_retrieval_equals_gold_at_the_application_time(stack, view):
    rows = list(stack.rows.values())
    features = names.VIEWS[view]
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
            entity_df=entities, features=[f"{view}:{name}" for name in features]
        )
        .to_df()
    )
    assert len(frame) == len(entities)
    frame = frame.astype(object).where(frame.notna(), None)
    found = {
        (r["sk_id_curr"], r["event_timestamp"].to_pydatetime()): r for r in frame.to_dict("records")
    }
    for expected in rows:
        record = found[expected["sk_id_curr"], expected["event_timestamp"]]
        assert {name: record[name] for name in features} == {n: expected[n] for n in features}
    # Before the application, and for an unknown applicant: null, never 0 or ''.
    for key in ((rows[0]["sk_id_curr"], early), (999, NOW)):
        assert all(found[key][name] is None for name in features), key


def test_materialize_picks_up_history_corrections_and_leaves_streamed_views_alone(stack):
    applicant = 23
    stream(stack, applicant)
    original = list(stack.rows.values())
    cli.main(["materialize"])
    assert stack.online(applicant).values == gold(stack, applicant)
    # dbt corrects values without moving the application timestamp.
    corrected = dict(
        stack.rows[applicant],
        prev_refused_count=123.0,
        cc_utilization_avg=None,
        amt_credit=5.0,
        bureau_debt_sum=5.0,
    )
    try:
        stack.replace_gold(
            [corrected if r["sk_id_curr"] == applicant else r for r in original]
        )
        cli.main(["materialize"])
        history = {name: corrected[name] for name in names.HISTORY_FEATURES}
        assert stack.online(applicant).values == gold(stack, applicant) | history
    finally:
        stack.replace_gold(original)
        cli.main(["materialize"])
    assert stack.online(applicant).values == gold(stack, applicant)


@pytest.mark.parametrize(("source", "applicant"), list(zip(PUSHED, (24, 25), strict=True)))
def test_a_streamed_view_takes_only_newer_rows_and_changes_no_other(stack, source, applicant):
    stream(stack, applicant)
    features = PUSHED[source]
    column = "amt_credit" if source == names.APPLICATION_PUSH_SOURCE else "bureau_debt_sum"

    def send(at: datetime, value: float) -> float:
        values = {name: stack.rows[applicant][name] for name in features}
        stack.push(source, [row(applicant, at, values | {column: value})])
        return stack.online(applicant).values[column]

    # Late and repeated messages are dropped; one microsecond later is applied.
    assert send(NOW + timedelta(seconds=1), 7.0) == 7.0
    assert send(NOW, 1.0) == 7.0
    assert send(NOW + timedelta(seconds=1), 2.0) == 7.0
    assert send(NOW + timedelta(seconds=1, microseconds=1), 3.0) == 3.0
    assert stack.online(applicant).values == gold(stack, applicant) | {column: 3.0}


@pytest.mark.parametrize(
    ("source", "view", "only"),
    [
        (names.APPLICATION_PUSH_SOURCE, names.APPLICATION_VIEW, {"name_contract_type": "Cash"}),
        (names.APPLICATION_PUSH_SOURCE, names.APPLICATION_VIEW, {"amt_credit": 1.0}),
        (names.BUREAU_PUSH_SOURCE, names.BUREAU_VIEW, {"bureau_loan_count": 0.0}),
    ],
)
def test_nulls_replace_values_even_when_a_column_is_null_in_the_whole_push(
    stack, source, view, only
):
    features = PUSHED[source]
    applicant = 6_000 + list(features).index(next(iter(only)))

    def send(at: datetime, values: dict) -> dict:
        stack.push(source, [row(applicant, at, dict.fromkeys(features) | values)])
        columns = stack.columns(applicant)
        return {name: columns[f"{view}__{name}"]["values"][0] for name in features}

    first = {name: stack.rows[1][name] for name in features}
    assert send(NOW, first) == first
    assert send(NOW + timedelta(seconds=1), only) == dict.fromkeys(features) | only


def test_feast_ignores_a_push_that_holds_no_value_at_all(stack):
    """A limit of Feast 0.69 (the server still answers 200): an application that states nothing
    leaves the applicant unknown. Bureau rows are never like that, their counts are numbers."""
    source = names.APPLICATION_PUSH_SOURCE
    stack.push(source, [row(8_000, NOW, dict.fromkeys(names.APPLICATION_FEATURES))])
    assert stack.online(8_000) is None


# A row of record.application as Debezium delivers it, with the source's "not applicable" codes.
APPLICATION_ROW = {
    "sk_id_curr": 7_000,
    "amt_income_total": 100_000.0,
    "amt_credit": 300_000.0,
    "amt_annuity": 15_000.0,
    "amt_goods_price": 0.0,
    "cnt_children": 1,
    "cnt_fam_members": 3.0,
    "region_population_relative": 0.02,
    "region_rating_client": 2,
    "days_birth": -12_000,
    "days_employed": core.DAYS_EMPLOYED_SENTINEL,
    "days_registration": -3_000.0,
    "days_id_publish": -1_500,
    "own_car_age": None,
    "ext_source_1": None,
    "ext_source_2": 0.5,
    "ext_source_3": 0.25,
    "name_contract_type": "Cash loans",
    "code_gender": "XNA",
    "flag_own_car": "N",
    "flag_own_realty": "Y",
    "name_income_type": "Pensioner",
    "name_education_type": "Higher education",
    "name_family_status": "Married",
    "name_housing_type": "House / apartment",
    "occupation_type": None,
    "organization_type": "XNA",
}


def test_the_writer_brings_source_rows_to_the_model_input(stack, monkeypatch):
    """core.py -> the Avro topic schemas -> the feature writer -> Feast -> the reader."""
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    server = serve(0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    registry = Registry(f"http://127.0.0.1:{server.server_address[1]}")

    def over_the_topic(topic: str, schema: str, record: dict) -> dict:
        return registry.decode(registry.encode(topic, schema, record))

    change = core.parse_change(
        "application",
        {"op": "c", "after": APPLICATION_ROW, "source": {"lsn": 5, "ts_us": 1_780_000_000_000_001}},
    )
    [(_, application)] = core.apply_application(core.MapDict(), change)
    bureau = {"sk_id_curr": 7_000, "event_timestamp": 1_780_000_000_000_002, "source_lsn": 6}
    bureau |= core.bureau_features([(True, 1000.0, 400.0, None, -10)])
    apply_ddl(clickhouse())
    writer = Writer(clickhouse(), FeastPush(stack.push_url))
    try:
        assert stack.online(7_000) is None
        written = over_the_topic(APPLICATION.topic, "application_features", application)
        assert writer.write(APPLICATION, [written]) == 1
        assert writer.write(BUREAU, [over_the_topic(BUREAU.topic, "bureau_features", bureau)]) == 1
    finally:
        server.shutdown()

    found = stack.online(7_000)
    assert found.event_timestamp == datetime(1970, 1, 1, tzinfo=UTC) + timedelta(
        microseconds=1_780_000_000_000_001
    )
    assert found.values == absent(names.HISTORY_FEATURES) | core.bureau_features(
        [(True, 1000.0, 400.0, None, -10)]
    ) | {
        "amt_income_total": 100_000.0,
        "amt_credit": 300_000.0,
        "amt_annuity": 15_000.0,
        "amt_goods_price": 0.0,
        "cnt_children": 1.0,
        "cnt_fam_members": 3.0,
        "region_population_relative": 0.02,
        "region_rating_client": 2.0,
        "age_years": 12_000 / 365.25,
        "employed_years": None,
        "registration_years": 3_000 / 365.25,
        "id_publish_years": 1_500 / 365.25,
        "own_car_age": None,
        "ext_source_1": None,
        "ext_source_2": 0.5,
        "ext_source_3": 0.25,
        "ext_source_mean": 0.375,
        "credit_income_ratio": 3.0,
        "annuity_income_ratio": 0.15,
        "credit_goods_ratio": None,
        "name_contract_type": "Cash loans",
        "code_gender": None,
        "flag_own_car": "N",
        "flag_own_realty": "Y",
        "name_income_type": "Pensioner",
        "name_education_type": "Higher education",
        "name_family_status": "Married",
        "name_housing_type": "House / apartment",
        "occupation_type": None,
        "organization_type": None,
    }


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


def test_each_view_has_one_producer(stack):
    store = feature_store()
    assert {
        view.name: (view.stream_source and view.stream_source.name, [f.name for f in view.features])
        for view in store.list_feature_views()
    } == {
        names.APPLICATION_VIEW: (names.APPLICATION_PUSH_SOURCE, list(names.APPLICATION_FEATURES)),
        names.BUREAU_VIEW: (names.BUREAU_PUSH_SOURCE, list(names.BUREAU_FEATURES)),
        names.HISTORY_VIEW: (None, list(names.HISTORY_FEATURES)),
    }
    service = store.get_feature_service(names.FEATURE_SERVICE)
    assert [p.name for p in service.feature_view_projections] == list(names.VIEWS)
    # The writer and the job spell the same names without importing the feature code.
    assert (APPLICATION.push_source, APPLICATION.features) == (
        names.APPLICATION_PUSH_SOURCE,
        names.APPLICATION_FEATURES,
    )
    assert (BUREAU.push_source, BUREAU.features) == (
        names.BUREAU_PUSH_SOURCE,
        names.BUREAU_FEATURES,
    )


def test_the_registry_lives_in_the_feast_schema(stack):
    with psycopg.connect(
        host=os.environ["APP_DB_HOST"],
        port=os.environ["APP_DB_PORT"],
        user=os.environ["APP_DB_USER"],
        dbname=os.environ["APP_DB_NAME"],
    ) as connection:
        schemas = connection.execute(
            "SELECT DISTINCT table_schema FROM information_schema.tables "
            "WHERE table_name IN ('feature_views', 'entities', 'feature_services')"
        ).fetchall()
    assert schemas == [("feast",)]


def test_redis_url_is_translated_for_feast():
    assert redis_connection_string("redis://:s%40cret@feast-redis:6379/0") == (
        "feast-redis:6379,db=0,socket_timeout=2,socket_connect_timeout=2,password=s@cret"
    )
    with pytest.raises(ValueError):
        redis_connection_string("feast-redis:6379")
    with pytest.raises(ValueError):
        redis_connection_string("redis://:a%2Cb@feast-redis:6379")
