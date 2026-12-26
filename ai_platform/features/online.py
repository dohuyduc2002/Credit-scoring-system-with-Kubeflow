"""One applicant's model input from an answer of Feast's ``/get-online-features``.

Used by everything that reads the online store (the KServe transformer and the agents' tool), so
they cannot disagree about what a missing row means. Needs neither Feast nor the model libraries.
"""

from __future__ import annotations

import math
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime

from ai_platform.features import names

# The feature server's timestamp for "no row in the online store".
MISSING = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class OnlineFeatures:
    event_timestamp: datetime  # of the application row
    values: dict[str, float | str | None]


def request_body(sk_id_curr: int) -> dict:
    return {
        "feature_service": names.FEATURE_SERVICE,
        "entities": {names.ENTITY_KEY: [sk_id_curr]},
        "full_feature_names": True,
    }


def assemble(
    document: dict, numeric: Collection[str], zero_when_missing: Collection[str]
) -> OnlineFeatures | None:
    """Returns ``None`` when the stream has not delivered this application.

    An applicant with no bureau record or no earlier loan has no row in that view. Counts and sums
    are then zero (`zero_when_missing`, the contract's non-nullable columns), the rest unknown: the
    same as in the gold table the model was trained on. Raises ``KeyError``, ``IndexError``,
    ``TypeError`` or ``ValueError`` when the answer does not have the expected shape.
    """
    columns = dict(zip(document["metadata"]["feature_names"], document["results"], strict=True))
    values: dict[str, float | str | None] = {}
    stamps: dict[str, datetime] = {}
    for view, features in names.VIEWS.items():
        for name in features:
            column = columns[f"{view}__{name}"]
            value = column["values"][0]
            if value is not None and name in numeric:
                value = float(value)  # "NaN" and "Infinity" arrive as strings
                value = value if math.isfinite(value) else None
            values[name] = value
        # Every field of a view carries the row's timestamp.
        stamps[view] = datetime.fromisoformat(columns[f"{view}__{features[0]}"]["event_timestamps"][0])
    if stamps[names.APPLICATION_VIEW] == MISSING:
        return None
    for view, features in names.VIEWS.items():
        if stamps[view] == MISSING:
            values |= {name: 0.0 if name in zero_when_missing else None for name in features}
    return OnlineFeatures(stamps[names.APPLICATION_VIEW], values)
