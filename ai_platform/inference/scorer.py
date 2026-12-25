"""Client for the KServe ``credit-scorer`` V2 endpoint."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

import httpx

from ai_platform.ml.contract import FeatureContract

RETRY_STATUSES = frozenset({502, 503, 504})


class ScorerUnavailable(Exception):
    """The scorer could not be reached or is not ready."""


class ScorerError(Exception):
    """The scorer answered with something this API cannot use."""


@dataclass(frozen=True)
class Score:
    probability: float
    decline: bool
    model_version: str


class Scorer:
    def __init__(
        self,
        client: httpx.AsyncClient,
        model: str,
        contract: FeatureContract,
        retries: int,
        backoff: float = 0.05,
    ) -> None:
        self.client = client
        self.model = model
        self.contract = contract
        self.retries = retries
        self.backoff = backoff

    def _tensors(self, rows: list[dict]) -> list[dict]:
        return [
            {
                "name": name,
                "shape": [len(rows)],
                "datatype": "FP64" if name in self.contract.numeric else "BYTES",
                "data": [row.get(name) for row in rows],
            }
            for name in self.contract.features
        ]

    async def score(self, rows: list[dict]) -> list[Score]:
        payload = {"inputs": self._tensors(rows)}
        url = f"/v2/models/{self.model}/infer"
        for attempt in range(self.retries + 1):
            try:
                response = await self.client.post(url, json=payload)
            except httpx.TransportError as error:  # includes timeouts
                failure = f"{type(error).__name__}"
            else:
                if response.status_code not in RETRY_STATUSES:
                    return self._parse(response, len(rows))
                failure = f"HTTP {response.status_code}"
            if attempt < self.retries:
                await asyncio.sleep(self.backoff * 2**attempt)
        raise ScorerUnavailable(failure)

    def _parse(self, response: httpx.Response, rows: int) -> list[Score]:
        if response.status_code != 200:
            raise ScorerError(f"scorer returned HTTP {response.status_code}")
        try:
            body = response.json()
            outputs = {output["name"]: output["data"] for output in body["outputs"]}
            version = str(body["model_version"])
            scores = [
                Score(float(probability), decision == 1, version)
                for probability, decision in zip(
                    outputs["probability_default"], outputs["decision"], strict=True
                )
            ]
        except (KeyError, TypeError, ValueError) as error:
            raise ScorerError("scorer response does not match the contract") from error
        if len(scores) != rows:
            raise ScorerError("scorer returned the wrong number of rows")
        return scores

    async def ready(self) -> None:
        try:
            response = await self.client.get(f"/v2/models/{self.model}/ready")
        except httpx.TransportError as error:
            raise ScorerUnavailable(type(error).__name__) from error
        if response.status_code != 200:
            raise ScorerUnavailable(f"HTTP {response.status_code}")
