"""MLflow traces of the analyses: graph stages, prompts, tool calls and token use.

Off unless MLFLOW_TRACKING_URI is set. Traces are sent in the background, so a run neither fails nor waits
when MLflow is down. ANALYTICS_TRACE_CONTENT=false keeps the tree, timings and token counts and drops
prompts, answers, tool data and error messages; the default is true, because the model sees only aggregated
metrics with small groups suppressed.
"""

import contextlib
import contextvars
import logging
import os
import threading
import time

from opentelemetry.trace import Status

log = logging.getLogger("analytics")

EXPERIMENT = "credit-analytics"
HIDDEN = "[not captured]"
STARTUP_SECONDS = 5  # the longest the process start waits for MLflow
RETRY_SECONDS = 30

_mlflow = None  # the mlflow module once traces can be sent


def start() -> None:
    """Connect in the background. Until the server has answered, runs are not traced."""
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        return
    # A server that is down costs the background threads seconds, not minutes.
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "10")
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")
    os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    tried = threading.Event()
    threading.Thread(target=_connect, args=(tried,), name="mlflow-connect", daemon=True).start()
    tried.wait(STARTUP_SECONDS)


def _connect(tried: threading.Event) -> None:
    global _mlflow
    while _mlflow is None:
        try:
            import mlflow

            mlflow.set_experiment(os.environ.get("MLFLOW_EXPERIMENT_NAME", EXPERIMENT))
            processors = [_pause_is_not_an_error]
            if os.environ.get("ANALYTICS_TRACE_CONTENT", "true").lower() == "false":
                processors.append(_hide_content)
            mlflow.tracing.configure(span_processors=processors)
            # Inline: the scoping agent is async, and its spans must stay under its stage.
            mlflow.langchain.autolog(run_tracer_inline=True, silent=True)
            _mlflow = mlflow
        except Exception as error:
            log.warning("no MLflow traces yet, trying again in %s s: %s", RETRY_SECONDS, error)
        tried.set()
        if _mlflow is None:
            time.sleep(RETRY_SECONDS)


# MLflow has no public way to remove a span's events or its error message, hence `span._span`.
def _pause_is_not_an_error(span) -> None:
    """LangGraph raises GraphInterrupt to wait at a gate, and MLflow records that as a failure."""
    if any(event.attributes.get("exception.type") == "GraphInterrupt" for event in span.events):
        span.set_status("OK")
        span._span._events = []


def _hide_content(span) -> None:
    if span.inputs is not None:
        span.set_inputs(HIDDEN)
    if span.outputs is not None:
        span.set_outputs(HIDDEN)
    if span.status.description:
        # set_status would keep the message: OpenTelemetry does not repeat a code.
        span._span._status = Status(span._span.status.status_code)
    span._span._events = []  # exception events quote what failed


@contextlib.contextmanager
def analysis(analysis_id: str):
    """Traces started in this block belong to one analysis: its session, and a tag to search by."""
    if _mlflow is None:
        yield
        return
    with _mlflow.tracing.context(session_id=analysis_id, tags={"analysis_id": analysis_id}):
        yield


def detached() -> contextvars.Context:
    """A context with nothing of the caller's but its trace span, if there is one."""
    context = contextvars.Context()
    if _mlflow is not None and (span := _mlflow.get_current_active_span()) is not None:
        from mlflow.tracing.provider import set_span_in_context

        context.run(set_span_in_context, span)
    return context
