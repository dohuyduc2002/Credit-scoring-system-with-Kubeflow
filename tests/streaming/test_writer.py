"""The feature writer against a real ClickHouse and a store with Feast's ordering rule."""

from __future__ import annotations

import json
import threading
import urllib.request
from datetime import UTC, datetime, timedelta

import pytest

from data_platform.db import clickhouse
from data_platform.streaming.writer import (
    APPLICATION,
    BUREAU,
    FeastPush,
    Feed,
    Writer,
    apply_ddl,
)
from tests.data_platform.servers import start_clickhouse
from tests.streaming.online_store import OnlineStore, serve

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
# The column of each feed that the tests change.
VALUE = {APPLICATION: "amt_credit", BUREAU: "bureau_debt_sum"}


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
    client.command("TRUNCATE TABLE stream.application_features")
    client.command("TRUNCATE TABLE stream.bureau_features")
    return client


@pytest.fixture(params=[APPLICATION, BUREAU], ids=["application", "bureau"])
def feed(request) -> Feed:
    return request.param


def record(feed: Feed, lsn: int, value: float, applicant: int = 1, at: datetime = NOW) -> dict:
    """A decoded topic record; every feature but the one under test is null where it can be."""
    row = {"sk_id_curr": applicant, "event_timestamp": at, "source_lsn": lsn}
    row |= dict.fromkeys(feed.features)
    if feed is BUREAU:
        row |= dict.fromkeys(feed.features[:-1], 1.0)  # only the newest credit's age is nullable
    return row | {VALUE[feed]: value}


def stored(client, feed: Feed) -> list[tuple]:
    return client.query(
        f"SELECT sk_id_curr, source_lsn, {VALUE[feed]}, event_timestamp "
        f"FROM {feed.table} FINAL ORDER BY sk_id_curr"
    ).result_rows


def online_value(online: OnlineStore, feed: Feed, applicant: int = 1) -> float:
    return online.rows[feed.push_source][applicant][VALUE[feed]]


def test_the_last_of_many_changes_in_one_instant_wins_across_batches_and_restarts(table, feed):
    online = OnlineStore()
    Writer(table, online).write(feed, [record(feed, lsn, float(lsn)) for lsn in range(1, 6)])
    Writer(table, online).write(feed, [record(feed, lsn, float(lsn)) for lsn in range(6, 9)])
    Writer(table, online).write(feed, [record(feed, 9, 9.0)])  # a new process each time
    assert online_value(online, feed) == 9.0
    # The true event time is kept in ClickHouse; only the pushed one moves forward.
    rows = [(*r[:3], r[3].replace(tzinfo=UTC)) for r in stored(table, feed)]
    assert rows == [(1, 9, 9.0, NOW)]
    pushed = online.rows[feed.push_source][1]["event_timestamp"]
    assert pushed == NOW + timedelta(microseconds=2)


def test_redelivered_older_records_are_ignored(table, feed):
    online = OnlineStore()
    writer = Writer(table, online)
    writer.write(feed, [record(feed, 5, 5.0)])
    assert writer.write(feed, [record(feed, 3, 3.0), record(feed, 4, 4.0)]) == 0
    assert writer.write(feed, [record(feed, 5, 5.0)]) == 1  # the same record again is harmless
    assert online_value(online, feed) == 5.0
    assert stored(table, feed)[0][1] == 5


def test_each_feed_has_its_own_table_push_source_and_versions(table):
    online = OnlineStore()
    writer = Writer(table, online)
    writer.write(APPLICATION, [record(APPLICATION, 50, 1.0)])
    writer.write(BUREAU, [record(BUREAU, 2, 2.0)])  # older LSN than the application's
    assert online_value(online, APPLICATION) == 1.0 and online_value(online, BUREAU) == 2.0
    assert [r[1] for r in stored(table, APPLICATION)] == [50]
    assert [r[1] for r in stored(table, BUREAU)] == [2]
    assert set(online.rows) == {"applicant_application_push", "applicant_bureau_push"}


def test_missing_values_stay_null_in_the_table_and_the_push(table):
    online = OnlineStore()
    Writer(table, online).write(APPLICATION, [record(APPLICATION, 1, 1.0)])
    pushed = online.rows[APPLICATION.push_source][1]
    assert pushed["name_contract_type"] is None and pushed["ext_source_mean"] is None
    columns = ", ".join(APPLICATION.features)
    [row] = table.query(f"SELECT {columns} FROM stream.application_features").result_rows
    assert dict(zip(APPLICATION.features, row, strict=True)) == dict.fromkeys(
        APPLICATION.features
    ) | {"amt_credit": 1.0}


class Unavailable(OnlineStore):
    def __init__(self, inner: OnlineStore, after_delivery: bool) -> None:
        super().__init__()
        self.inner, self.after_delivery = inner, after_delivery

    def push(self, feed, rows):
        if self.after_delivery:
            self.inner.push(feed, rows)
        raise ConnectionError("store went away")


@pytest.mark.parametrize("after_delivery", [False, True])
def test_a_crash_during_the_push_never_hides_the_newest_value(table, feed, after_delivery):
    online = OnlineStore()
    with pytest.raises(ConnectionError):
        Writer(table, Unavailable(online, after_delivery)).write(feed, [record(feed, 1, 1.0)])
    # The uncommitted batch is delivered again, now with a newer record in it.
    Writer(table, online).write(feed, [record(feed, 1, 1.0), record(feed, 2, 2.0)])
    assert online_value(online, feed) == 2.0


@pytest.mark.parametrize("after_delivery", [False, True])
def test_a_redelivered_record_reaches_the_store_after_a_crash(table, feed, after_delivery):
    online = OnlineStore()
    with pytest.raises(ConnectionError):
        Writer(table, Unavailable(online, after_delivery)).write(feed, [record(feed, 1, 1.0)])
    Writer(table, online).write(feed, [record(feed, 1, 1.0)])
    assert online_value(online, feed) == 1.0


def test_the_http_push_sends_columns_with_microsecond_timestamps(table):
    server = serve(0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        writer = Writer(table, FeastPush(url))
        writer.write(BUREAU, [record(BUREAU, 1, 1.0), record(BUREAU, 1, 7.0, applicant=2)])
        writer.write(BUREAU, [record(BUREAU, 2, 2.0)])
        writer.write(APPLICATION, [record(APPLICATION, 1, 3.0)])
        with urllib.request.urlopen(f"{url}/rows") as response:
            online = json.load(response)
    finally:
        server.shutdown()
    bureau, application = (online[feed.push_source] for feed in (BUREAU, APPLICATION))
    assert bureau["1"]["bureau_debt_sum"] == 2.0 and bureau["2"]["bureau_debt_sum"] == 7.0
    assert bureau["1"]["event_timestamp"] == "2026-01-01 12:00:00.000001+00:00"
    assert set(application["1"]) == {"sk_id_curr", "event_timestamp", *APPLICATION.features}
    assert application["1"]["amt_credit"] == 3.0
