"""PyFlink job: CDC application, bureau and bureau_balance -> application features, bureau
features, merged bureau rows and risk alerts.

    homecredit.record.application
        -> decode (bad records to credit.dlq)
        -> features per sk_id_curr           -> credit.application-features

    homecredit.record.bureau, .bureau_balance
        -> decode (bad records to credit.dlq)
        -> merge per sk_id_bureau            -> credit.bureau-merged
        -> features per sk_id_curr           -> credit.bureau-features
                                             -> credit.risk-alerts (from both stages)

Checkpointing, state backend, restart strategy and parallelism come from the Flink
configuration (infra/kubernetes/streaming/flink.yaml). Sinks are transactional, so
read_committed consumers see every result once. Every operator has a fixed uid, which keeps
savepoints usable across upgrades.

State: live rows are the materialised source tables the aggregates are computed from, so
they never expire (their size is bounded by the source). The application stage keeps one LSN
per applicant, which does not expire either. Delete markers and balances that
arrived before their credit expire after STATE_TTL_DAYS: both only bridge re-delivery and
reordering between topics, which last minutes (a connector restart replays from its last
committed offset), so seven days leaves room for a long outage without growing for ever.
"""

from __future__ import annotations

import os

from pyflink.common import Duration, Row, Time, Types, WatermarkStrategy
from pyflink.common.serialization import RowFieldExtractorSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction, ProcessFunction
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig
from pyflink.table import StreamTableEnvironment

from data_platform.streaming import core
from data_platform.streaming.codec import DecodeError, Registry
from data_platform.streaming.topics import (
    ALERTS_TOPIC,
    APPLICATION_FEATURES_TOPIC,
    DLQ_TOPIC,
    FEATURES_TOPIC,
    MERGED_TOPIC,
    SOURCE_GROUP,
    SOURCE_TOPICS,
)

STATE_TTL_DAYS = 7
MAX_PARALLELISM = 128  # fixed for the life of the state: it defines the key groups
OUT_OF_ORDERNESS_SECONDS = 5

_PICKLED = Types.PICKLED_BYTE_ARRAY()
_BYTES = Types.PRIMITIVE_ARRAY(Types.BYTE())
_KEY_VALUE = Types.ROW([_BYTES, _BYTES])

DLQ = OutputTag("dlq", _KEY_VALUE)
MERGED = OutputTag("merged", _PICKLED)
ALERTS = OutputTag("alerts", _PICKLED)


class Decode(ProcessFunction):
    def __init__(self, table: str, registry_url: str) -> None:
        self.table, self.registry_url = table, registry_url

    def open(self, runtime_context):
        self.registry = Registry(self.registry_url)
        self.rejected = runtime_context.get_metrics_group().counter("dlq_records")

    def process_element(self, record, ctx):
        key, value, partition, offset = record[0], record[1], record[2], record[3]
        try:
            yield core.parse_change(self.table, self.registry.decode(value))
        except (DecodeError, ValueError) as error:
            self.rejected.inc()
            letter = {
                "source_topic": SOURCE_TOPICS[self.table],
                "source_partition": partition,
                "source_offset": offset,
                "reason": str(error),
                "payload": None if value is None else bytes(value),
            }
            encoded = self.registry.encode(DLQ_TOPIC, "dead_letter", letter)
            yield DLQ, Row(bytes(key or b""), encoded)


class EventTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value.ts_us // 1000


def _expiring(name: str) -> MapStateDescriptor:
    descriptor = MapStateDescriptor(name, _PICKLED, _PICKLED)
    ttl = (
        StateTtlConfig.new_builder(Time.days(STATE_TTL_DAYS))
        .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
        .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .build()
    )
    descriptor.enable_time_to_live(ttl)
    return descriptor


class Application(KeyedProcessFunction):
    """Keyed by sk_id_curr."""

    def open(self, runtime_context):
        self.version = runtime_context.get_map_state(
            MapStateDescriptor("version", _PICKLED, _PICKLED)
        )
        self.duplicates = runtime_context.get_metrics_group().counter("duplicate_records")

    def process_element(self, change, ctx):
        for kind, payload in core.apply_application(self.version, change):
            if kind == "features":
                yield payload
            else:
                self.duplicates.inc()


class Merge(KeyedProcessFunction):
    """Keyed by sk_id_bureau."""

    def open(self, runtime_context):
        def live(name):
            return runtime_context.get_map_state(MapStateDescriptor(name, _PICKLED, _PICKLED))

        self.state = core.MergeState(
            bureau=live("bureau"),
            bureau_deleted=runtime_context.get_map_state(_expiring("bureau-deleted")),
            balances=live("balances"),
            balances_deleted=runtime_context.get_map_state(_expiring("balances-deleted")),
            orphans=runtime_context.get_map_state(_expiring("orphans")),
        )
        metrics = runtime_context.get_metrics_group()
        self.duplicates = metrics.counter("duplicate_records")
        self.late = metrics.counter("late_records")

    def process_element(self, change, ctx):
        # Late data is applied like any other: the LSN, not the clock, decides what wins.
        if change.ts_us // 1000 < ctx.timer_service().current_watermark():
            self.late.inc()
        for kind, payload in core.merge(self.state, change):
            if kind == "credit":
                yield payload
            elif kind == "merged":
                yield MERGED, payload
            elif kind == "alert":
                yield ALERTS, payload
            else:
                self.duplicates.inc()


class Features(KeyedProcessFunction):
    """Keyed by sk_id_curr."""

    def open(self, runtime_context):
        self.credits = runtime_context.get_map_state(
            MapStateDescriptor("credits", _PICKLED, _PICKLED)
        )
        self.meta = runtime_context.get_map_state(MapStateDescriptor("meta", _PICKLED, _PICKLED))

    def process_element(self, event, ctx):
        for kind, payload in core.apply_credit(self.credits, self.meta, event):
            if kind == "features":
                yield payload
            else:
                yield ALERTS, payload


class Encode(MapFunction):
    """A record -> Row(key, value) in the Confluent wire format."""

    def __init__(self, registry_url: str, topic: str, schema: str, key: tuple[str, ...]) -> None:
        self.registry_url, self.topic, self.schema, self.key = registry_url, topic, schema, key

    def open(self, runtime_context):
        self.registry = Registry(self.registry_url)

    def map(self, record):
        key = "|".join(str(record[column]) for column in self.key).encode()
        return Row(key, self.registry.encode(self.topic, self.schema, record))


def _source(t_env: StreamTableEnvironment, table: str, bootstrap: str):
    """Raw key and value bytes plus their position, which the dead-letter record needs."""
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE cdc_{table} (
            k BYTES,
            v BYTES,
            p INT METADATA FROM 'partition' VIRTUAL,
            o BIGINT METADATA FROM 'offset' VIRTUAL
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{SOURCE_TOPICS[table]}',
            'properties.bootstrap.servers' = '{bootstrap}',
            'properties.group.id' = '{SOURCE_GROUP}',
            'scan.startup.mode' = 'earliest-offset',
            'key.format' = 'raw',
            'key.fields' = 'k',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
    """)
    return t_env.to_data_stream(t_env.from_path(f"cdc_{table}"))


def _sink(stream, bootstrap: str, topic: str, uid: str) -> None:
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_key_serialization_schema(RowFieldExtractorSchema(0))
        .set_value_serialization_schema(RowFieldExtractorSchema(1))
        .build()
    )
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix(f"credit-{uid}")
        # Longer than the longest outage a checkpoint is expected to survive, and within
        # the broker's transaction.max.timeout.ms (15 minutes by default).
        .set_property("transaction.timeout.ms", "900000")
        .build()
    )
    stream.sink_to(sink).name(topic).uid(uid)


def build(env: StreamExecutionEnvironment, bootstrap: str, registry_url: str) -> None:
    env.set_max_parallelism(MAX_PARALLELISM)
    t_env = StreamTableEnvironment.create(env)
    # Fixed uids for the Kafka source operators that the Table API plans.
    t_env.get_config().set("table.exec.uid.generation", "ALWAYS")

    watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(OUT_OF_ORDERNESS_SECONDS)
        )
        .with_idleness(Duration.of_seconds(30))
        .with_timestamp_assigner(EventTime())
    )
    changes = {}
    # The sources are planned in this order (core.KEY_COLUMNS), which keeps their uids.
    for table in SOURCE_TOPICS:
        decoded = (
            _source(t_env, table, bootstrap)
            .process(Decode(table, registry_url), output_type=_PICKLED)
            .name(f"decode-{table}")
            .uid(f"decode-{table}")
        )
        _sink(decoded.get_side_output(DLQ), bootstrap, DLQ_TOPIC, f"sink-dlq-{table}")
        changes[table] = decoded

    merged = (
        changes["bureau"]
        .union(changes["bureau_balance"])
        .assign_timestamps_and_watermarks(watermarks)
        .uid("watermarks")
        .key_by(lambda change: change.row["sk_id_bureau"], key_type=Types.LONG())
        .process(Merge(), output_type=_PICKLED)
        .name("merge-bureau")
        .uid("merge-bureau")
    )
    features = (
        merged.key_by(lambda event: event[0], key_type=Types.LONG())
        .process(Features(), output_type=_PICKLED)
        .name("bureau-features")
        .uid("bureau-features")
    )
    application = (
        changes["application"]
        .key_by(lambda change: change.row["sk_id_curr"], key_type=Types.LONG())
        .process(Application(), output_type=_PICKLED)
        .name("application-features")
        .uid("application-features")
    )

    def publish(stream, topic: str, schema: str, key: tuple[str, ...], uid: str) -> None:
        encoded = (
            stream.map(Encode(registry_url, topic, schema, key), output_type=_KEY_VALUE)
            .name(f"encode-{uid}")
            .uid(f"encode-{uid}")
        )
        _sink(encoded, bootstrap, topic, f"sink-{uid}")

    publish(merged.get_side_output(MERGED), MERGED_TOPIC, "bureau_merged",
            ("sk_id_bureau", "months_balance"), "merged")  # fmt: skip
    publish(features, FEATURES_TOPIC, "bureau_features", ("sk_id_curr",), "features")
    publish(application, APPLICATION_FEATURES_TOPIC, "application_features", ("sk_id_curr",),
            "application")  # fmt: skip
    alerts = merged.get_side_output(ALERTS).union(features.get_side_output(ALERTS))
    publish(alerts, ALERTS_TOPIC, "risk_alert", ("sk_id_curr",), "alerts")


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    build(env, os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["SCHEMA_REGISTRY_URL"])
    env.execute("bureau-merge")


if __name__ == "__main__":
    # Run through the importable module, so that the functions are pickled by reference.
    from data_platform.streaming.flink import job

    job.main()
