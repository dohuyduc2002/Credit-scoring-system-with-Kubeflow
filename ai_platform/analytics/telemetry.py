"""Prometheus metrics of the analytics service."""

from langchain_core.callbacks import BaseCallbackHandler
from prometheus_client import Counter, Histogram

RUNS = Counter("analytics_runs_total", "Analyses that reached an end state", ["status"])
STAGE_SECONDS = Histogram("analytics_stage_duration_seconds", "Duration of a workflow stage", ["stage"])
MODEL_CALLS = Counter("analytics_model_calls_total", "Model calls", ["role"])
MODEL_TOKENS = Counter("analytics_model_tokens_total", "Model tokens", ["role", "kind"])


class Usage(BaseCallbackHandler):
    def __init__(self, role: str) -> None:
        self.role = role

    def on_llm_end(self, response, **kwargs) -> None:
        MODEL_CALLS.labels(self.role).inc()
        for generations in response.generations:
            for generation in generations:
                usage = getattr(getattr(generation, "message", None), "usage_metadata", None) or {}
                for kind in ("input", "output"):
                    MODEL_TOKENS.labels(self.role, kind).inc(usage.get(f"{kind}_tokens", 0))
