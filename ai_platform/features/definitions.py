"""Entity, sources, views and the model's feature service, generated from the gold contract."""

from __future__ import annotations

from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, PushSource, ValueType
from feast.infra.offline_stores.contrib.clickhouse_offline_store.clickhouse_source import (
    ClickhouseSource,
)
from feast.types import Float64, String

from ai_platform.features import names
from ai_platform.ml.contract import load_contract


def objects() -> list:
    """Everything ``apply`` registers, in dependency order."""
    contract = load_contract()
    fields = {
        name: Field(name=name, dtype=Float64 if name in contract.numeric else String)
        for name in contract.features
    }
    applicant = Entity(name="applicant", join_keys=[contract.key], value_type=ValueType.INT64)
    gold = ClickhouseSource(
        name="gold_feat_applicant_credit",
        table=contract.table,
        timestamp_field="event_timestamp",
        created_timestamp_column="created_at",
    )
    # Feast requires every pushed row to carry the columns its batch source names, so the push
    # source gets its own without a created timestamp.
    push = PushSource(
        name=names.PUSH_SOURCE,
        batch_source=ClickhouseSource(
            name="gold_feat_applicant_bureau",
            table=contract.table,
            timestamp_field="event_timestamp",
        ),
    )
    # No TTL: an application's features stay valid until the next dbt run replaces them.
    batch = FeatureView(
        name=names.BATCH_VIEW,
        entities=[applicant],
        schema=list(fields.values()),
        source=gold,
        ttl=timedelta(0),
    )
    stream = FeatureView(
        name=names.STREAM_VIEW,
        entities=[applicant],
        schema=[fields[name] for name in names.BUREAU_FEATURES],
        source=push,
        ttl=timedelta(0),
    )
    service = FeatureService(name=names.FEATURE_SERVICE, features=[batch, stream])
    return [applicant, gold, push, batch, stream, service]
