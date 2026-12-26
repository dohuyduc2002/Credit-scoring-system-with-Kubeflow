"""Feast's feature server with only the routes one role needs.

The stock server also exposes writes and materialisation on the same port, and its
authentication needs OIDC or Kubernetes RBAC. Two deployments split the surface instead:
``read`` for the model's transformer and the agents' tool, ``push`` for the feature writer,
each with its own NetworkPolicy.
"""

from __future__ import annotations

from feast.feature_server import get_app
from starlette.types import ASGIApp, Receive, Scope, Send

from ai_platform.features.config import feature_store

ROUTES = {
    "read": frozenset({("GET", "/health"), ("POST", "/get-online-features")}),
    "push": frozenset({("GET", "/health"), ("POST", "/push")}),
}
REGISTRY_TTL_SECONDS = 60


def restrict(app: ASGIApp, allowed: frozenset[tuple[str, str]]) -> ASGIApp:
    async def guarded(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan" or (
            scope["type"] == "http" and (scope["method"], scope["path"]) in allowed
        ):
            await app(scope, receive, send)
        elif scope["type"] == "http":
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b""})

    return guarded


def _create(role: str) -> ASGIApp:
    return restrict(get_app(feature_store(), REGISTRY_TTL_SECONDS), ROUTES[role])


def read_app() -> ASGIApp:
    return _create("read")


def push_app() -> ASGIApp:
    return _create("push")
