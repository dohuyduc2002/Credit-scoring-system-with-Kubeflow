"""Prometheus metrics and OTLP tracing."""

from __future__ import annotations

import httpx
from fastapi import FastAPI
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CollectorRegistry, Counter, Histogram


class Metrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "credit_api_requests_total",
            "HTTP requests",
            ["route", "method", "status"],
            registry=self.registry,
        )
        self.latency = Histogram(
            "credit_api_request_seconds", "HTTP latency", ["route"], registry=self.registry
        )
        self.predictions = Counter(
            "credit_api_predictions_total", "Predictions", ["decision"], registry=self.registry
        )
        self.log_failures = Counter(
            "credit_api_prediction_log_failures_total",
            "Predictions that could not be written to ops.prediction_log",
            registry=self.registry,
        )


def setup_tracing(app: FastAPI, clients: list[httpx.AsyncClient], endpoint: str) -> TracerProvider:
    provider = TracerProvider(resource=Resource.create({SERVICE_NAME: "credit-api"}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    FastAPIInstrumentor.instrument_app(
        app, tracer_provider=provider, excluded_urls="healthz,readyz,metrics"
    )
    for client in clients:
        HTTPXClientInstrumentor().instrument_client(client, tracer_provider=provider)
    return provider
