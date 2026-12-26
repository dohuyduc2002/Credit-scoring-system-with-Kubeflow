"""The two feature topics -> ClickHouse database stream and Feast's push sources.

    credit.application-features -> stream.application_features, applicant_application_push
    credit.bureau-features      -> stream.bureau_features,      applicant_bureau_push

    python -m data_platform.streaming.writer

Environment: KAFKA_BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, FEAST_SERVER_URL, CLICKHOUSE_*.

At least once, idempotent by source_lsn: offsets are committed only after both stores have
accepted the batch, and an older source_lsn is ignored. Feast silently drops a push whose
event_timestamp is not after the stored one, so per applicant the pushed timestamp rises
with every source_lsn. It is recorded in ClickHouse *before* the push: a restart then knows
every timestamp that may already be online.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from clickhouse_connect.driver.client import Client
from confluent_kafka import Consumer, Producer

from data_platform.db import clickhouse
from data_platform.streaming.codec import DecodeError, Registry
from data_platform.streaming.core import APPLICATION_FEATURES, BUREAU_FEATURES
from data_platform.streaming.topics import APPLICATION_FEATURES_TOPIC, DLQ_TOPIC, FEATURES_TOPIC

GROUP = "feature-writer"
BATCH = 500
HEARTBEAT = Path(os.environ.get("HEARTBEAT_FILE", "/tmp/feature-writer.alive"))
DDL = Path(__file__).parent / "sql" / "stream.sql"
log = logging.getLogger("feature-writer")


@dataclass(frozen=True)
class Feed:
    """One feature topic and where its records go."""

    topic: str
    push_source: str
    table: str
    features: tuple[str, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return ("sk_id_curr", "event_timestamp", "source_lsn", *self.features, "pushed_timestamp")


APPLICATION = Feed(
    APPLICATION_FEATURES_TOPIC,
    "applicant_application_push",
    "stream.application_features",
    APPLICATION_FEATURES,
)
BUREAU = Feed(FEATURES_TOPIC, "applicant_bureau_push", "stream.bureau_features", BUREAU_FEATURES)
FEEDS = (APPLICATION, BUREAU)


class FeatureStore(Protocol):
    def push(self, feed: Feed, rows: list[dict]) -> None:
        """Make the rows (sk_id_curr, event_timestamp, the feed's features) readable online."""


class FeastPush:
    """The Feast feature server's /push endpoint; needs no Feast or Redis credentials here.

    Feast answers 200 but stores nothing when no row of a push has any value. Bureau counts are
    never null, so only an application that states nothing at all can be lost this way.
    """

    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/") + "/push"

    def push(self, feed: Feed, rows: list[dict]) -> None:
        columns = {
            name: [row[name] for row in rows]
            for name in ("sk_id_curr", "event_timestamp", *feed.features)
        }
        columns["event_timestamp"] = [
            t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for t in columns["event_timestamp"]
        ]
        body = {"push_source_name": feed.push_source, "to": "online", "df": columns}
        request = urllib.request.Request(
            self.url, json.dumps(body).encode(), {"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=30):
            pass  # any non-2xx status raises


def apply_ddl(client: Client) -> None:
    for statement in DDL.read_text().split(";\n"):
        code = "\n".join(x for x in statement.splitlines() if not x.startswith("--")).strip()
        if code:
            client.command(code)


class Writer:
    def __init__(self, client: Client, store: FeatureStore) -> None:
        self.client, self.store = client, store

    def _stored(self, feed: Feed, applicants: list[int]) -> dict[int, tuple[int, datetime]]:
        result = self.client.query(
            "SELECT sk_id_curr, source_lsn, toUnixTimestamp64Micro(pushed_timestamp) "
            f"FROM {feed.table} FINAL WHERE sk_id_curr IN {{ids:Array(Int64)}}",
            parameters={"ids": applicants},
        )
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        return {k: (lsn, epoch + timedelta(microseconds=us)) for k, lsn, us in result.result_rows}

    def write(self, feed: Feed, records: list[dict]) -> int:
        """Store a batch of one feed's records; returns the number of applicants written."""
        latest: dict[int, dict] = {}
        for record in records:
            seen = latest.get(record["sk_id_curr"])
            if seen is None or record["source_lsn"] > seen["source_lsn"]:
                latest[record["sk_id_curr"]] = record
        if not latest:
            return 0
        stored = self._stored(feed, list(latest))
        rows = []
        for applicant, record in latest.items():
            pushed = record["event_timestamp"]
            if applicant in stored:
                lsn, last = stored[applicant]
                if record["source_lsn"] < lsn:
                    continue  # a replay of something already superseded
                if record["source_lsn"] == lsn:
                    pushed = last  # recorded before a crash: push it again, unchanged
                else:
                    pushed = max(pushed, last + timedelta(microseconds=1))
            rows.append(record | {"pushed_timestamp": pushed})
        if rows:
            self.client.insert(
                feed.table,
                [[row[column] for column in feed.columns] for row in rows],
                column_names=feed.columns,
            )
            pushed_rows = [row | {"event_timestamp": row["pushed_timestamp"]} for row in rows]
            self.store.push(feed, pushed_rows)
        return len(rows)


def run(writer: Writer, consumer: Consumer, registry: Registry, bootstrap: str,
        stop: list[bool]) -> None:  # fmt: skip
    dead_letters = Producer({"bootstrap.servers": bootstrap})
    consumer.subscribe([feed.topic for feed in FEEDS])
    while not stop:
        HEARTBEAT.touch()
        records: dict[str, list[dict]] = {feed.topic: [] for feed in FEEDS}
        messages = consumer.consume(BATCH, timeout=1.0)
        for message in messages:
            if message.error():
                log.warning("consume: %s", message.error())
                continue
            try:
                records[message.topic()].append(registry.decode(message.value()))
            except DecodeError as error:
                letter = {
                    "source_topic": message.topic(),
                    "source_partition": message.partition(),
                    "source_offset": message.offset(),
                    "reason": str(error),
                    "payload": message.value(),
                }
                value = registry.encode(DLQ_TOPIC, "dead_letter", letter)
                dead_letters.produce(DLQ_TOPIC, value, message.key())
        if dead_letters.flush(30):
            raise RuntimeError("dead letters were not delivered")
        delay = 1.0
        while True:
            try:
                for feed in FEEDS:  # repeating a feed that had succeeded changes nothing
                    writer.write(feed, records[feed.topic])
                break
            except Exception:  # either store may be down; nothing is committed until both work
                if stop:
                    return
                log.exception("write failed, retrying in %.0f s", delay)
                time.sleep(delay)
                delay = min(delay * 2, 30.0)
                HEARTBEAT.touch()
        if any(not message.error() for message in messages):
            consumer.commit(asynchronous=False)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    client = clickhouse()
    apply_ddl(client)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    stop: list[bool] = []
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.append(True))
    try:
        run(
            Writer(client, FeastPush(os.environ["FEAST_SERVER_URL"])),
            consumer,
            Registry(os.environ["SCHEMA_REGISTRY_URL"]),
            bootstrap,
            stop,
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
