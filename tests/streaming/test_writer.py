"""The feature writer against a real ClickHouse and a store with Feast's ordering rule."""

from __future__ import annotations

import json
import threading
import urllib.request
from datetime import UTC, datetime, timedelta

import pytest

from data_platform.db import clickhouse
from data_platform.streaming.writer import FeastPush, Writer, apply_ddl
from tests.data_platform.servers import start_clickhouse
from tests.streaming.online_store import OnlineStore, serve

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def client():
    server = start_clickhouse()
    env = next(server)
    with pytest.MonkeyPatch.context() as patch:
        for key, value in env.items():
            patch.setenv(key, value)
        patch.setenv("no_proxy", "127.0.0.1")
        yield clickhouse()
    next(server, None)


@pytest.fixture
def table(client):
    apply_ddl(client)
    client.command("TRUNCATE TABLE stream.bureau_features")
    return client


def record(lsn: int, debt: float, applicant: int = 1, at: datetime = NOW) -> dict:
    return {"sk_id_curr": applicant, "event_timestamp": at, "source_lsn": lsn,
            "bureau_loan_count": 1.0, "bureau_active_count": 1.0, "bureau_credit_sum": 10.0,
            "bureau_debt_sum": debt, "bureau_overdue_sum": 0.0,
            "bureau_days_credit_max": None}  # fmt: skip


def stored(client) -> list[tuple]:
    return client.query(
        "SELECT sk_id_curr, source_lsn, bureau_debt_sum, event_timestamp "
        "FROM stream.bureau_features FINAL ORDER BY sk_id_curr"
    ).result_rows


def test_the_last_of_many_changes_in_one_instant_wins_across_batches_and_restarts(table):
    online = OnlineStore()
    Writer(table, online).write([record(lsn, float(lsn)) for lsn in range(1, 6)])
    Writer(table, online).write([record(lsn, float(lsn)) for lsn in range(6, 9)])
    Writer(table, online).write([record(9, 9.0)])  # a new process each time
    assert online.rows[1]["bureau_debt_sum"] == 9.0
    # The true event time is kept in ClickHouse; only the pushed one moves forward.
    assert [(*r[:3], r[3].replace(tzinfo=UTC)) for r in stored(table)] == [(1, 9, 9.0, NOW)]
    assert online.rows[1]["event_timestamp"] == NOW + timedelta(microseconds=2)


def test_redelivered_older_records_are_ignored(table):
    online = OnlineStore()
    writer = Writer(table, online)
    writer.write([record(5, 5.0)])
    assert writer.write([record(3, 3.0), record(4, 4.0)]) == 0
    assert writer.write([record(5, 5.0)]) == 1  # the same record again is harmless
    assert online.rows[1]["bureau_debt_sum"] == 5.0
    assert stored(table)[0][1] == 5


class Unavailable(OnlineStore):
    def __init__(self, inner: OnlineStore, after_delivery: bool) -> None:
        super().__init__()
        self.inner, self.after_delivery = inner, after_delivery

    def push(self, rows):
        if self.after_delivery:
            self.inner.push(rows)
        raise ConnectionError("store went away")


@pytest.mark.parametrize("after_delivery", [False, True])
def test_a_crash_during_the_push_never_hides_the_newest_value(table, after_delivery):
    online = OnlineStore()
    with pytest.raises(ConnectionError):
        Writer(table, Unavailable(online, after_delivery)).write([record(1, 1.0)])
    # The uncommitted batch is delivered again, now with a newer record in it.
    Writer(table, online).write([record(1, 1.0), record(2, 2.0)])
    assert online.rows[1]["bureau_debt_sum"] == 2.0


@pytest.mark.parametrize("after_delivery", [False, True])
def test_a_redelivered_record_reaches_the_store_after_a_crash(table, after_delivery):
    online = OnlineStore()
    with pytest.raises(ConnectionError):
        Writer(table, Unavailable(online, after_delivery)).write([record(1, 1.0)])
    Writer(table, online).write([record(1, 1.0)])
    assert online.rows[1]["bureau_debt_sum"] == 1.0


def test_the_http_push_sends_columns_with_microsecond_timestamps(table):
    server = serve(0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        writer = Writer(table, FeastPush(url))
        writer.write([record(1, 1.0), record(1, 7.0, applicant=2)])
        writer.write([record(2, 2.0)])
        with urllib.request.urlopen(f"{url}/rows") as response:
            online = json.load(response)
    finally:
        server.shutdown()
    assert online["1"]["bureau_debt_sum"] == 2.0 and online["2"]["bureau_debt_sum"] == 7.0
    assert online["1"]["event_timestamp"] == "2026-01-01 12:00:00.000001+00:00"
