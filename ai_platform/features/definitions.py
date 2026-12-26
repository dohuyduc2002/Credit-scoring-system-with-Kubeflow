"""Entity, sources, views and the model's feature service, generated from the gold contract.

One view per producer (names.py): the stream pushes the application and the bureau history,
`materialize` loads the history of earlier loans from gold.
"""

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

    def view(name: str, source) -> FeatureView:
        # No TTL: an applicant's values stay valid until their producer replaces them.
        return FeatureView(
            name=name,
            entities=[applicant],
            schema=[fields[feature] for feature in names.VIEWS[name]],
            source=source,
            ttl=timedelta(0),
        )

    # Feast requires every pushed row to carry the columns its batch source names, so each push
    # source gets its own without a created timestamp.
    def push(name: str, batch_source: str) -> PushSource:
        return PushSource(
            name=name,
            batch_source=ClickhouseSource(
                name=batch_source, table=contract.table, timestamp_field="event_timestamp"
            ),
        )

    gold = ClickhouseSource(
        name="gold_feat_applicant_credit",
        table=contract.table,
        timestamp_field="event_timestamp",
        created_timestamp_column="created_at",
    )
    application_push = push(names.APPLICATION_PUSH_SOURCE, "gold_feat_applicant_application")
    bureau_push = push(names.BUREAU_PUSH_SOURCE, "gold_feat_applicant_bureau")
    views = [
        view(names.APPLICATION_VIEW, application_push),
        view(names.BUREAU_VIEW, bureau_push),
        view(names.HISTORY_VIEW, gold),
    ]
    service = FeatureService(name=names.FEATURE_SERVICE, features=views)
    return [applicant, gold, application_push, bureau_push, *views, service]
