"""HTTP shell shared by the MCP servers: auth, size limit, probes, metrics, traces and errors."""

import functools
import hmac
import json
import logging
import os
import time
from collections.abc import Callable

import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from ai_platform.agents.settings import ConfigError, require

log = logging.getLogger("credit_agents")
tracer = trace.get_tracer("credit_agents")

MAX_REQUEST_BYTES = 64 * 1024
MIN_TOKEN_LENGTH = 16
PUBLIC_PATHS = frozenset({"/healthz", "/readyz", "/metrics"})
READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True)

TOOL_CALLS = Counter("mcp_tool_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_SECONDS = Histogram("mcp_tool_duration_seconds", "MCP tool call duration", ["server", "tool"])


class ToolFailure(Exception):
    """An expected failure whose code and message are safe to show to the caller."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _error(code: str, message: str) -> ToolError:
    return ToolError(json.dumps({"error": {"code": code, "message": message}}))


def add_tool(server: MCPServer, fn: Callable, description: str) -> None:
    """Register a read-only tool with metrics, and errors that leak no internals."""
    name = fn.__name__

    @functools.wraps(fn)
    def call(*args, **kwargs):
        start = time.perf_counter()
        outcome = "internal_error"
        try:
            result = fn(*args, **kwargs)
            outcome = "ok"
            return result
        except ToolFailure as failure:
            outcome = failure.code
            raise _error(failure.code, failure.message) from None
        except Exception:
            log.exception("tool %s failed", name)
            raise _error("internal_error", "the tool failed; see server logs") from None
        finally:
            TOOL_CALLS.labels(server.name, name, outcome).inc()
            TOOL_SECONDS.labels(server.name, name).observe(time.perf_counter() - start)

    server.add_tool(call, name=name, description=description, annotations=READ_ONLY, structured_output=True)


class BearerAuth:
    """Reject every request without the shared token, except probes and metrics."""

    def __init__(self, app: ASGIApp, token: str) -> None:
        self.app = app
        self.expected = f"Bearer {token}".encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["path"] not in PUBLIC_PATHS:
            supplied = dict(scope["headers"]).get(b"authorization", b"")
            if not hmac.compare_digest(supplied, self.expected):
                response = JSONResponse(
                    {"error": {"code": "unauthorized", "message": "missing or invalid bearer token"}},
                    status_code=401,
                    headers={"WWW-Authenticate": "Bearer"},
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


def build_app(server: MCPServer, token: str, ready: Callable[[], None]) -> ASGIApp:
    """ASGI app serving stateless JSON MCP on POST /mcp. `ready` raises when a dependency is unusable."""
    if len(token) < MIN_TOKEN_LENGTH:
        raise ConfigError(f"MCP_AUTH_TOKEN must have at least {MIN_TOKEN_LENGTH} characters")

    @server.custom_route("/healthz", methods=["GET"])
    async def healthz(_: Request) -> Response:
        return PlainTextResponse("ok")

    @server.custom_route("/readyz", methods=["GET"])
    def readyz(_: Request) -> Response:
        try:
            ready()
        except Exception:
            log.warning("readiness check failed", exc_info=True)
            return PlainTextResponse("not ready", status_code=503)
        return PlainTextResponse("ready")

    @server.custom_route("/metrics", methods=["GET"])
    async def metrics(_: Request) -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    app = server.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        stateless_http=True,
        max_request_body_size=MAX_REQUEST_BYTES,
        host="0.0.0.0",
    )
    return BearerAuth(app, token)


def configure_tracing(service_name: str) -> None:
    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        return
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)


def serve(server: MCPServer, ready: Callable[[], None]) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    configure_tracing(server.name)
    app = build_app(server, require("MCP_AUTH_TOKEN"), ready)
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), access_log=False)
