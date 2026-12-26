"""The whole pipeline, real processes end to end. Tests run in order and share one stack.

    python tests/streaming/e2e/fetch.py $STREAMING_E2E_HOME
    CLICKHOUSE_BINARY=... STREAMING_E2E_HOME=... \
      uv run --project data_platform/streaming pytest -c tests/streaming/pytest.ini \
      -m e2e tests/streaming/e2e
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from collections import Counter
from pathlib import Path

import pytest

from data_platform.generation.config import GeneratorConfig
from data_platform.streaming import source
from data_platform.streaming.codec import schema_text
from data_platform.streaming.core import APPLICATION_FEATURES
from data_platform.streaming.topics import (
    ALERTS_TOPIC,
    APPLICATION_FEATURES_TOPIC,
    DLQ_TOPIC,
    FEATURES_TOPIC,
    MERGED_TOPIC,
    SOURCE_TOPICS,
)
from tests.streaming.e2e.parity import (
    application_differences,
    dbt_features,
    differences,
    stream_applications,
    stream_features,
)
from tests.streaming.e2e.stack import ROOT, Stack, wait

pytestmark = pytest.mark.e2e
CONFIG = GeneratorConfig(rows=120, seed=11, shards=4, late_rate=0.15, future_rate=0.08)


def flink_python(work: Path) -> str:
    if python := os.environ.get("STREAMING_FLINK_PYTHON"):
        return python
    venv = work / "flink-venv"
    env = os.environ | {"UV_PROJECT_ENVIRONMENT": str(venv)}
    subprocess.run(
        ["uv", "sync", "--project", ROOT / "data_platform/streaming/flink", "--frozen"],
        env=env, check=True,
    )  # fmt: skip
    return str(venv / "bin" / "python")


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    home = os.environ.get("STREAMING_E2E_HOME")
    if not home:
        pytest.skip("set STREAMING_E2E_HOME (see e2e/fetch.py)")
    work = Path(os.environ.get("STREAMING_E2E_WORK") or tmp_path_factory.mktemp("e2e"))
    stack = Stack(Path(home), work, flink_python(work))
    saved = dict(os.environ)
    try:
        stack.start()
        os.environ.update(stack.clickhouse_env | stack.source_env)
        os.environ["no_proxy"] = "127.0.0.1,localhost"
        with source.connect(autocommit=True) as conn:
            conn.execute(source.ddl())
            source.seed(conn, CONFIG)
        stack.start_connect()
        stack.start_flink()
        stack.submit()
        stack.start_writer()
        yield stack
    finally:
        stack.close()
        os.environ.clear()
        os.environ.update(saved)


def db():
    return source.connect(autocommit=True)


def sql(statement: str, *params) -> list[tuple]:
    with db() as conn:
        cursor = conn.execute(statement, params or None)
        return cursor.fetchall() if cursor.description else []


def assert_parity(stack: Stack, timeout: float = 120.0) -> dict[int, tuple]:
    """The stream converges to what dbt computes from the same rows, nulls included."""
    applications, expected = dbt_features(stack.work)

    def differing() -> tuple[dict, dict]:
        return application_differences(applications), differences(expected)

    try:
        wait(lambda: not any(differing()), "parity with dbt", timeout)
    except AssertionError:
        raise AssertionError(f"stream differs from dbt: {differing()}") from None
    stack.checkpoint_twice()
    assert differing() == ({}, {})
    return expected


def alerts(stack: Stack) -> list[dict]:
    return stack.consume(ALERTS_TOPIC)


def settle(stack: Stack) -> None:
    stack.wait_source_consumed()
    stack.checkpoint_twice()


def test_initial_snapshot_matches_dbt(stack):
    expected = assert_parity(stack)
    with_history = [row for row in expected.values() if row[0] > 0]
    assert len(expected) == CONFIG.rows and len(with_history) > 60
    assert any(row[4] > 0 for row in with_history)  # some applicants are overdue
    # Loading history is not a change worth a review.
    assert alerts(stack) == []
    assert stack.consume(DLQ_TOPIC) == []


def test_replayed_inserts_updates_and_deletes_match_dbt(stack):
    with db() as conn:
        done = source.replay(conn, CONFIG, changes=300, rate=60)
    assert {"insert_bureau", "debt", "overdue", "delete_credit", "status"} <= set(done), done
    assert_parity(stack)


def test_an_inserted_application_reaches_the_online_store(stack):
    applicant = sql("SELECT max(sk_id_curr) + 1 FROM record.application")[0][0]
    # A seeded application under a new id, with the source's "not applicable" codes.
    changed = {"sk_id_curr": applicant, "days_employed": 365243, "code_gender": "XNA",
               "amt_income_total": 90000.0, "amt_credit": 270000.0}  # fmt: skip
    sql("INSERT INTO record.application SELECT r.* FROM record.application a, "
        "jsonb_populate_record(a, %s::jsonb) r ORDER BY a.sk_id_curr LIMIT 1",
        json.dumps(changed))  # fmt: skip

    def online() -> dict | None:
        return stack.online("applicant_application_push").get(applicant)

    wait(online, "the application online")
    row = online()
    assert set(row) == {"sk_id_curr", "event_timestamp", *APPLICATION_FEATURES}
    assert (row["amt_credit"], row["credit_income_ratio"]) == (270000.0, 3.0)
    assert row["employed_years"] is None and row["code_gender"] is None
    assert_parity(stack)

    sql("UPDATE record.application SET amt_credit = 450000 WHERE sk_id_curr = %s", applicant)
    wait(lambda: online()["credit_income_ratio"] == 5.0, "the update online")

    # A push cannot delete: the last row stays.
    before = online()
    sql("DELETE FROM record.application WHERE sk_id_curr = %s", applicant)
    settle(stack)
    assert online() == before and applicant in stream_applications()
    assert [r["amt_credit"] for r in stack.consume(APPLICATION_FEATURES_TOPIC)
            if r["sk_id_curr"] == applicant] == [270000.0, 450000.0]  # fmt: skip


def applicant_with_credits(minimum: int = 2) -> tuple[int, list[int]]:
    rows = sql(
        "SELECT sk_id_curr, array_agg(sk_id_bureau ORDER BY sk_id_bureau) FROM record.bureau "
        "GROUP BY sk_id_curr HAVING count(*) >= %s AND bool_and(days_credit <= 0) "
        "ORDER BY sk_id_curr LIMIT 1",
        minimum,
    )
    return rows[0]


def test_an_update_and_deletes_change_the_features(stack):
    applicant, credits = applicant_with_credits()
    before = stream_features()[applicant]
    old_debt = sql("SELECT coalesce(amt_credit_sum_debt, 0) FROM record.bureau "
                   "WHERE sk_id_bureau = %s", credits[0])[0][0]  # fmt: skip
    sql("UPDATE record.bureau SET amt_credit_sum_debt = %s WHERE sk_id_bureau = %s",
        old_debt + 1000, credits[0])  # fmt: skip
    wait(lambda: stream_features()[applicant][3] == pytest.approx(before[3] + 1000), "the update")

    sql("DELETE FROM record.bureau WHERE sk_id_bureau = %s", credits[0])
    wait(lambda: stream_features()[applicant][0] == before[0] - 1, "one credit fewer")
    sql("DELETE FROM record.bureau WHERE sk_id_curr = %s", applicant)
    empty = (0.0, 0.0, 0.0, 0.0, 0.0, None)
    wait(lambda: stream_features()[applicant] == empty, "no credit left")
    wait(lambda: stack.online()[applicant]["bureau_loan_count"] == 0.0, "the online store")
    assert stack.online()[applicant]["bureau_days_credit_max"] is None
    assert_parity(stack)


def test_duplicates_and_out_of_order_events_change_nothing(stack):
    settle(stack)
    old = {t: stack.consume(t, raw=True) for t in SOURCE_TOPICS.values()}

    def counts() -> tuple[int, ...]:
        topics = (APPLICATION_FEATURES_TOPIC, FEATURES_TOPIC, ALERTS_TOPIC)
        return tuple(len(stack.consume(topic)) for topic in topics)

    published = counts()
    applications, features = stream_applications(), stream_features()
    for topic, records in old.items():
        assert len(records) > 100
        # Every change again, newest first: duplicates, and older versions after newer ones.
        stack.produce(topic, records[::-1])
    settle(stack)
    assert counts() == published
    assert (stream_applications(), stream_features()) == (applications, features)
    assert stack.job_running()


def test_malformed_records_go_to_the_dead_letter_topic(stack):
    topic = SOURCE_TOPICS["bureau"]
    wrong_shape = stack.registry.encode(
        "test.wrong-shape", "risk_alert",
        {"alert_id": "x", "sk_id_curr": 1, "rule": "r", "observed_value": 1.0, "threshold": 0.0,
         "event_timestamp": 0},
    )  # fmt: skip
    stack.produce(topic, [(b"bad-1", b"this is not avro"), (b"bad-2", wrong_shape)])
    stack.produce(SOURCE_TOPICS["application"], [(b"bad-3", b"nor is this")])
    settle(stack)
    letters = {key: stack.registry.decode(value) for key, value in
               stack.consume(DLQ_TOPIC, raw=True)}  # fmt: skip
    assert "magic byte" in letters[b"bad-1"]["reason"]
    assert "unsupported operation" in letters[b"bad-2"]["reason"]
    assert letters[b"bad-1"]["payload"] == b"this is not avro"
    assert letters[b"bad-1"]["source_topic"] == topic
    assert letters[b"bad-3"]["source_topic"] == SOURCE_TOPICS["application"]
    assert stack.job_running() and schema_text("dead_letter")
    applicant, credits = applicant_with_credits(1)
    sql("UPDATE record.bureau SET amt_credit_sum = 123456.5 WHERE sk_id_bureau = %s", credits[0])
    assert_parity(stack)


def test_each_rule_crossing_raises_exactly_one_alert(stack):
    # An applicant with nothing overdue and a credit without a severe month.
    applicant, credit, months = sql(
        "SELECT b.sk_id_curr, b.sk_id_bureau, array_agg(bb.months_balance) "
        "FROM record.bureau b JOIN record.bureau_balance bb USING (sk_id_bureau) "
        "WHERE b.days_credit <= 0 AND NOT EXISTS (SELECT 1 FROM record.bureau o WHERE "
        "o.sk_id_curr = b.sk_id_curr AND o.amt_credit_sum_overdue > 0) "
        "AND NOT EXISTS (SELECT 1 FROM record.bureau_balance s WHERE s.sk_id_bureau = "
        "b.sk_id_bureau AND s.status IN ('3','4','5')) "
        "GROUP BY 1, 2 HAVING count(*) >= 2 ORDER BY 1, 2 LIMIT 1"
    )[0]
    settle(stack)
    seen = {a["alert_id"] for a in alerts(stack)}

    def overdue(amount: float) -> None:
        sql("UPDATE record.bureau SET amt_credit_sum_overdue = %s WHERE sk_id_bureau = %s",
            amount, credit)  # fmt: skip

    def status(value: str, month: int) -> None:
        sql("UPDATE record.bureau_balance SET status = %s "
            "WHERE sk_id_bureau = %s AND months_balance = %s", value, credit, month)  # fmt: skip

    for amount in (100.0, 200.0, 0.0, 50.0):  # crosses from zero twice
        overdue(amount)
    # The two months are different keys, hence possibly different partitions, so each step
    # is drained before the next: a crossing is judged in the order changes arrive.
    for value, month in (("3", 0), ("4", 1), ("0", 0), ("0", 1), ("5", 1)):
        status(value, months[month])  # 4: already severe; 5: severe again after clearing
        settle(stack)
    new = [a for a in alerts(stack) if a["alert_id"] not in seen]
    assert {a["sk_id_curr"] for a in new} == {applicant}
    assert Counter((a["rule"], a["observed_value"]) for a in new) == {
        ("new_overdue", 100.0): 1,
        ("new_overdue", 50.0): 1,
        ("severe_delinquency", 3.0): 1,
        ("severe_delinquency", 5.0): 1,
    }
    ids = [a["alert_id"] for a in alerts(stack)]
    assert len(ids) == len(set(ids))


def test_newest_value_wins_within_one_second_and_across_a_writer_restart(stack):
    applicant, credits = applicant_with_credits(1)
    with db() as conn:
        for index in range(40):
            if index == 20:
                stack.stop("writer", kill=True)
                stack.start_writer()
            conn.execute("UPDATE record.bureau SET amt_credit_sum_debt = %s "
                         "WHERE sk_id_bureau = %s", [float(index), credits[0]])  # fmt: skip
        conn.execute("UPDATE record.bureau SET amt_credit_sum_debt = 0 "
                     "WHERE sk_id_curr = %s AND sk_id_bureau <> %s", [applicant, credits[0]])  # fmt: skip
    wait(lambda: stack.online()[applicant]["bureau_debt_sum"] == 39.0, "the last value online")
    settle(stack)
    assert stack.online()[applicant]["bureau_debt_sum"] == 39.0
    assert stream_features()[applicant][3] == 39.0


def committed_versions_rise(stack: Stack) -> None:
    """Exactly once: no result of a rolled-back attempt is visible to a committed reader."""
    for topic in (APPLICATION_FEATURES_TOPIC, FEATURES_TOPIC):
        last: dict[int, int] = {}
        for record in stack.consume(topic):
            applicant, version = record["sk_id_curr"], record["source_lsn"]
            assert version > last.get(applicant, -1), (topic, applicant, version, last[applicant])
            last[applicant] = version


def replay_in_background(seed_changes: int) -> threading.Thread:
    def run() -> None:
        with db() as conn:
            source.replay(conn, CONFIG, changes=seed_changes, rate=40)

    thread = threading.Thread(target=run)
    thread.start()
    return thread


def test_killing_the_cluster_and_restoring_a_checkpoint_loses_and_doubles_nothing(stack):
    traffic = replay_in_background(320)
    time.sleep(3)
    wait(lambda: stack.completed_checkpoints()[1], "a retained checkpoint")
    stack.stop("flink-tm", kill=True)
    checkpoint = stack.completed_checkpoints()[1]
    stack.stop("flink-jm", kill=True)
    assert checkpoint.startswith("s3://credit-lake/flink/checkpoints/")
    time.sleep(2)  # changes keep arriving while the job is down
    assert traffic.is_alive()
    stack.start_flink()
    stack.submit(restore=checkpoint)
    traffic.join()
    assert_parity(stack)
    committed_versions_rise(stack)
    ids = [a["alert_id"] for a in alerts(stack)]
    assert len(ids) == len(set(ids))


def test_a_savepoint_upgrade_keeps_the_state(stack):
    out = stack.flink("stop", "--savepointPath", "s3://credit-lake/flink/savepoints", stack.job_id)
    savepoint = next(word for word in out.split() if word.startswith("s3://")).rstrip(".")
    with db() as conn:
        source.replay(conn, CONFIG, changes=80, rate=0)
    stack.submit(parallelism=1, restore=savepoint)
    assert_parity(stack)
    committed_versions_rise(stack)


def test_merged_rows_load_into_the_sink_table_and_equal_the_source_join(stack):
    """The ClickHouse sink connector itself is not run here: its jar could not be fetched.
    The committed records are inserted as JSON, which checks them against its target table."""
    from data_platform.db import clickhouse

    settle(stack)
    client = clickhouse()
    records = stack.consume(MERGED_TOPIC)
    columns = list(records[0])
    client.command("TRUNCATE TABLE stream.bureau_merged")
    client.insert("stream.bureau_merged", [[r[c] for c in columns] for r in records],
                  column_names=columns)  # fmt: skip
    merged = client.query(
        "SELECT sk_id_bureau, months_balance, sk_id_curr, status, amt_credit_sum_debt "
        "FROM stream.bureau_merged FINAL ORDER BY sk_id_bureau, months_balance"
    ).result_rows
    joined = sql(
        "SELECT sk_id_bureau, months_balance, sk_id_curr, status, amt_credit_sum_debt "
        "FROM record.bureau JOIN record.bureau_balance USING (sk_id_bureau) ORDER BY 1, 2"
    )
    assert [tuple(row) for row in merged] == joined
