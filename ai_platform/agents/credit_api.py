"""Client for the Credit API, the only source of scores and served features."""

from typing import Any

import httpx
from opentelemetry.propagate import inject

from ai_platform.agents.server import ToolFailure, tracer


class CreditApi:
    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self.client = httpx.Client(base_url=base_url, timeout=timeout)

    def features(self, sk_id_curr: int) -> dict[str, Any]:
        return self._call("GET", f"/v1/features/{sk_id_curr}")

    def predict_by_id(self, sk_id_curr: int) -> dict[str, Any]:
        return self._call("POST", "/v1/predictions/by-id", json={"sk_id_curr": sk_id_curr})

    def _call(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        headers: dict[str, str] = {}
        with tracer.start_as_current_span("credit_api.request"):
            inject(headers)
            try:
                response = self.client.request(method, path, headers=headers, **kwargs)
            except httpx.HTTPError as error:
                raise ToolFailure("upstream_unavailable", "the Credit API did not respond") from error
        if response.status_code == 404:
            raise ToolFailure("not_found", "no applicant with that sk_id_curr")
        if response.status_code != 200:
            raise ToolFailure("upstream_error", f"the Credit API returned HTTP {response.status_code}")
        try:
            body = response.json()
        except ValueError as error:
            raise ToolFailure("upstream_error", "the Credit API returned invalid JSON") from error
        if not isinstance(body, dict):
            raise ToolFailure("upstream_error", "the Credit API returned an unexpected shape")
        return body
