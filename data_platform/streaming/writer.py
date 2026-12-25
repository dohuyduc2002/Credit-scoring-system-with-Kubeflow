"""credit.bureau-features -> ClickHouse stream.bureau_features and the Feast push source.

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
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from clickhouse_connect.driver.client import Client
from confluent_kafka import Consumer, Producer

from data_platform.db import clickhouse
from data_platform.streaming.codec import DecodeError, Registry
from data_platform.streaming.topics import DLQ_TOPIC
from data_platform.streaming.topics import FEATURES_TOPIC as TOPIC

GROUP = "feature-writer"
PUSH_SOURCE = "applicant_bureau_push"
BATCH = 500
HEARTBEAT = Path(os.environ.get("HEARTBEAT_FILE", "/tmp/feature-writer.alive"))
FEATURES = (
    "bureau_loan_count",
    "bureau_active_count",
    "bureau_credit_sum",
    "bureau_debt_sum",
    "bureau_overdue_sum",
    "bureau_days_credit_max",
)
COLUMNS = ("sk_id_curr", "event_timestamp", "source_lsn", *FEATURES, "pushed_timestamp")
DDL = Path(__file__).parent / "sql" / "stream.sql"
log = logging.getLogger("feature-writer")


class FeatureStore(Protocol):
    def push(self, rows: list[dict]) -> None:
        """Make the rows (sk_id_curr, event_timestamp, six features) readable online."""


class FeastPush:
    """The Feast feature server's /push endpoint; needs no Feast or Redis credentials here."""

    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/") + "/push"

    def push(self, rows: list[dict]) -> None:
        columns = {
            name: [row[name] for row in rows]
            for name in ("sk_id_curr", "event_timestamp", *FEATURES)
        }
        columns["event_timestamp"] = [
            t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for t in columns["event_timestamp"]
        ]
        body = {"push_source_name": PUSH_SOURCE, "to": "online", "df": columns}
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

    def _stored(self, applicants: list[int]) -> dict[int, tuple[int, datetime]]:
        result = self.client.query(
            "SELECT sk_id_curr, source_lsn, toUnixTimestamp64Micro(pushed_timestamp) "
            "FROM stream.bureau_features FINAL WHERE sk_id_curr IN {ids:Array(Int64)}",
            parameters={"ids": applicants},
        )
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        return {k: (lsn, epoch + timedelta(microseconds=us)) for k, lsn, us in result.result_rows}

    def write(self, records: list[dict]) -> int:
        """Store a batch of feature records; returns the number of applicants written."""
        latest: dict[int, dict] = {}
        for record in records:
            seen = latest.get(record["sk_id_curr"])
            if seen is None or record["source_lsn"] > seen["source_lsn"]:
                latest[record["sk_id_curr"]] = record
        if not latest:
            return 0
        stored = self._stored(list(latest))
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
                "stream.bureau_features",
                [[row[column] for column in COLUMNS] for row in rows],
                column_names=COLUMNS,
            )
            self.store.push([row | {"event_timestamp": row["pushed_timestamp"]} for row in rows])
        return len(rows)


def run(writer: Writer, consumer: Consumer, registry: Registry, bootstrap: str,
        stop: list[bool]) -> None:  # fmt: skip
    dead_letters = Producer({"bootstrap.servers": bootstrap})
    consumer.subscribe([TOPIC])
    while not stop:
        HEARTBEAT.touch()
        records = []
        messages = consumer.consume(BATCH, timeout=1.0)
        for message in messages:
            if message.error():
                log.warning("consume: %s", message.error())
                continue
            try:
                records.append(registry.decode(message.value()))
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
                writer.write(records)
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
