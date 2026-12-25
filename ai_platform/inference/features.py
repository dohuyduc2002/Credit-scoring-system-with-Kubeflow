"""Online features from the Feast feature server.

The API talks HTTP instead of importing Feast: one in-cluster hop, in exchange for no Feast,
ClickHouse or SQL dependencies here and no registry or Redis credentials.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import httpx

from ai_platform.features import names
from ai_platform.ml.contract import FeatureContract

# The server's timestamp for "no row in Redis".
MISSING = datetime(1970, 1, 1, tzinfo=UTC)


class FeatureStoreUnavailable(Exception):
    """The feature server could not be reached or did not answer usably."""


@dataclass(frozen=True)
class Features:
    event_timestamp: datetime
    values: dict[str, float | str | None]
    bureau_source: Literal["batch", "stream"]


class FeatureClient:
    def __init__(self, client: httpx.AsyncClient, contract: FeatureContract) -> None:
        self.client = client
        self.contract = contract

    async def get(self, sk_id_curr: int) -> Features | None:
        """The applicant's batch row, with the bureau features replaced by newer stream values.

        The six stream values are taken together: they describe one state of the history.
        No margin is needed for timestamp skew, because a change that close to the
        application is part of both rows. Returns ``None`` without a batch row.
        """
        body = {
            "feature_service": names.FEATURE_SERVICE,
            "entities": {self.contract.key: [sk_id_curr]},
            "full_feature_names": True,
        }
        try:
            response = await self.client.post("/get-online-features", json=body)
            response.raise_for_status()
            document = response.json()
            columns = dict(
                zip(document["metadata"]["feature_names"], document["results"], strict=True)
            )
            batch = self._row(columns, names.BATCH_VIEW, self.contract.features)
            stream = self._row(columns, names.STREAM_VIEW, names.BUREAU_FEATURES)
        except httpx.HTTPError as error:  # transport errors, timeouts and error statuses
            raise FeatureStoreUnavailable(type(error).__name__) from error
        except (KeyError, IndexError, TypeError, ValueError) as error:
            raise FeatureStoreUnavailable("unexpected feature server response") from error
        event_timestamp, values = batch
        if event_timestamp == MISSING:
            return None
        streamed = stream[0] > event_timestamp
        if streamed:
            values |= stream[1]
        return Features(event_timestamp, values, "stream" if streamed else "batch")

    def _row(
        self, columns: dict, view: str, features: tuple[str, ...]
    ) -> tuple[datetime, dict[str, float | str | None]]:
        values = {}
        for name in features:
            value = columns[f"{view}__{name}"]["values"][0]
            if value is not None and name in self.contract.numeric:
                value = float(value)  # "NaN" and "Infinity" arrive as strings
                value = value if math.isfinite(value) else None
            values[name] = value
        # Every field of a view carries the row's timestamp.
        stamp = columns[f"{view}__{features[0]}"]["event_timestamps"][0]
        return datetime.fromisoformat(stamp), values

    async def ready(self) -> None:
        try:
            response = await self.client.get("/health")
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise FeatureStoreUnavailable(type(error).__name__) from error
