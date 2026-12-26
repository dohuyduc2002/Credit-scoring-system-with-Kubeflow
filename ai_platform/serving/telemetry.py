"""Tracing of the scorer's two processes, exported over OTLP when configured by the environment."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Does nothing until setup_tracing replaces it.
_tracer: trace.Tracer = trace.NoOpTracer()


def setup_tracing(service_name: str) -> None:
    """The provider is not made global: KServe's web framework would then trace every request it
    serves, kubelet probes and Prometheus scrapes included."""
    global _tracer
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        return
    provider = TracerProvider(resource=Resource.create({SERVICE_NAME: service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    _tracer = provider.get_tracer("credit_scorer")


@contextmanager
def span(name: str, **options) -> Iterator[trace.Span]:
    """A span that records an error's type only: its text may quote applicant data."""
    with _tracer.start_as_current_span(
        name, record_exception=False, set_status_on_exception=False, **options
    ) as current:
        try:
            yield current
        except Exception as error:
            current.set_status(trace.StatusCode.ERROR, type(error).__name__)
            raise
