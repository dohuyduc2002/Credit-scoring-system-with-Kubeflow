"""The Avro contracts and the wire format, against the registry stand-in."""

from __future__ import annotations

import json
import re
import threading
from datetime import UTC, datetime

import pytest

from ai_platform.features import names as feature_names
from data_platform.streaming.codec import SCHEMA_DIR, DecodeError, Registry
from data_platform.streaming.writer import APPLICATION, BUREAU
from tests.streaming.registry import serve

ALERT = {"alert_id": "a", "sk_id_curr": 1, "rule": "new_overdue", "observed_value": 2.0,
         "threshold": 0.0, "event_timestamp": 1_000_000}  # fmt: skip


@pytest.fixture
def url(monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    server = serve(0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def test_records_round_trip_in_the_confluent_wire_format(url):
    payload = Registry(url).encode("credit.risk-alerts", "risk_alert", ALERT)
    assert payload[:1] == b"\x00"
    decoded = Registry(url).decode(payload)
    assert decoded == ALERT | {"event_timestamp": datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC)}


def test_every_contract_schema_is_accepted_by_the_parser(url):
    registry = Registry(url)
    names = sorted(path.stem for path in SCHEMA_DIR.glob("*.avsc"))
    assert names == [
        "application_features",
        "bureau_features",
        "bureau_merged",
        "dead_letter",
        "risk_alert",
    ]
    for name in names:
        registry._schema(registry.register(name, (SCHEMA_DIR / f"{name}.avsc").read_text()))


def test_the_clickhouse_sink_accepts_every_merged_column():
    """The type rules of clickhouse-kafka-connect 1.7.0 (ClickHouseWriter.validateDataSchema).

    A mismatch does not stop the connector: it sends every record to the dead-letter topic.
    """
    ddl = (SCHEMA_DIR.parent / "sql" / "stream.sql").read_text()
    table = re.search(r"stream\.bureau_merged \((.*?)\n\)", ddl, re.DOTALL)[1]
    columns = dict(re.findall(r"^\s+(\w+) (.+?),?$", table, re.MULTILINE))
    accepted = {
        "Int64": {"int", "long"},
        "Float64": {"int", "long", "float", "double"},
        "String": {"string"},
        "UInt8": {"boolean"},  # an Avro int is 32 bits wide and would be refused
    }
    fields = json.loads((SCHEMA_DIR / "bureau_merged.avsc").read_text())["fields"]
    assert [f["name"] for f in fields] == list(columns)
    for field in fields:
        column = columns[field["name"]]
        types = field["type"] if isinstance(field["type"], list) else [field["type"]]
        assert ("null" in types) == column.startswith("Nullable("), field["name"]
        base = column.removeprefix("Nullable(").removesuffix(")")
        assert set(types) - {"null"} <= accepted[base], field["name"]


@pytest.mark.parametrize(
    ("feed", "schema", "features"),
    [
        (APPLICATION, "application_features", feature_names.APPLICATION_FEATURES),
        (BUREAU, "bureau_features", feature_names.BUREAU_FEATURES),
    ],
)
def test_the_feature_topics_their_tables_and_feast_name_the_same_fields(feed, schema, features):
    fields = json.loads((SCHEMA_DIR / f"{schema}.avsc").read_text())["fields"]
    assert [f["name"] for f in fields] == ["sk_id_curr", "event_timestamp", "source_lsn", *features]
    ddl = (SCHEMA_DIR.parent / "sql" / "stream.sql").read_text()
    table = re.search(rf"{feed.table} \((.*?)\n\)", ddl, re.DOTALL)[1]
    columns = dict(re.findall(r"^\s+(\w+) (.+?),?$", table, re.MULTILINE))
    assert list(columns) == [f["name"] for f in fields] + ["pushed_timestamp"]
    for field in fields[3:]:
        types = field["type"] if isinstance(field["type"], list) else [field["type"]]
        column = columns[field["name"]]
        assert ("null" in types) == column.startswith("Nullable("), field["name"]
        base = column.removeprefix("Nullable(").removesuffix(")")
        assert set(types) - {"null"} == {{"Float64": "double", "String": "string"}[base]}
    assert feed.features == features and feed.push_source == {
        "application_features": feature_names.APPLICATION_PUSH_SOURCE,
        "bureau_features": feature_names.BUREAU_PUSH_SOURCE,
    }[schema]


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        (lambda good: None, "empty"),
        (lambda good: b"not avro at all", "magic byte"),
        (lambda good: b"\x00\x00\x00\x00\x63" + good[5:], "unknown schema id"),
        (lambda good: good[:8], "invalid Avro body"),
        (lambda good: good + b"tail", "left over"),
    ],
)
def test_bad_payloads_are_decode_errors(url, damage, reason):
    registry = Registry(url)
    good = registry.encode("credit.risk-alerts", "risk_alert", ALERT)
    with pytest.raises(DecodeError, match=reason):
        registry.decode(damage(good))


def test_an_unreachable_registry_is_not_blamed_on_the_record(monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with pytest.raises(OSError):
        Registry("http://127.0.0.1:9").decode(b"\x00\x00\x00\x00\x01xx")
