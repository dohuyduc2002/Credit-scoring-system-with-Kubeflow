"""Clients for the credit-scorer InferenceService, the only source of scores, and for the Feast
feature server, the online store that the stream fills."""

from typing import Any

import httpx
from opentelemetry.propagate import inject

from ai_platform.agents.server import ToolFailure, tracer
from ai_platform.features import online
from ai_platform.ml.contract import load_contract

PREDICT_PATH = "/v1/models/credit-scorer:predict"
NOT_FOUND = "no applicant with that sk_id_curr in the feature store"


class _Service:
    name: str

    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self.client = httpx.Client(base_url=base_url, timeout=timeout)

    def _post(self, path: str, body: dict) -> httpx.Response:
        headers: dict[str, str] = {}
        with tracer.start_as_current_span(f"{self.name}.request"):
            inject(headers)
            try:
                return self.client.post(path, json=body, headers=headers)
            except httpx.HTTPError as error:
                raise ToolFailure("upstream_unavailable", f"the {self.name} did not respond") from error

    def _document(self, response: httpx.Response) -> dict[str, Any]:
        if response.status_code != 200:
            raise ToolFailure("upstream_error", f"the {self.name} returned HTTP {response.status_code}")
        try:
            body = response.json()
        except ValueError as error:
            raise ToolFailure("upstream_error", f"the {self.name} returned invalid JSON") from error
        if not isinstance(body, dict):
            raise ToolFailure("upstream_error", f"the {self.name} returned an unexpected shape")
        return body


class Scorer(_Service):
    name = "scorer"

    def predict(self, sk_id_curr: int) -> Any:
        response = self._post(PREDICT_PATH, {"instances": [{"sk_id_curr": sk_id_curr}]})
        # The request is well formed, so the only thing left to reject is the applicant.
        if response.status_code == 400:
            raise ToolFailure("not_found", NOT_FOUND)
        return self._document(response).get("predictions")


class FeatureServer(_Service):
    name = "feature_server"

    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        super().__init__(base_url, timeout)
        contract = load_contract()
        self.numeric = contract.numeric
        self.zero_when_missing = frozenset(c.name for c in contract.columns if not c.nullable)

    def features(self, sk_id_curr: int) -> online.OnlineFeatures:
        document = self._document(self._post("/get-online-features", online.request_body(sk_id_curr)))
        try:
            found = online.assemble(document, self.numeric, self.zero_when_missing)
        except (KeyError, IndexError, TypeError, ValueError) as error:
            raise ToolFailure("upstream_error", f"the {self.name} returned an unexpected shape") from error
        if found is None:
            raise ToolFailure("not_found", NOT_FOUND)
        return found
