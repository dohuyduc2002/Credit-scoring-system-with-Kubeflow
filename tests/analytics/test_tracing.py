"""The analyses' traces and the collector's, on a real MLflow server with PostgreSQL as in production."""

import gzip
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import psycopg
import pytest
import yaml
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import Span
from psycopg.conninfo import make_conninfo

from ai_platform.analytics import tracing
from conftest import ROOT, free_port
from traced_run import QUESTION

INFRA = ROOT / "infra"


def values(chart: str) -> dict:
    return yaml.safe_load((INFRA / f"helm/{chart}/values.yaml").read_text())


@pytest.fixture(scope="module")
def mlflow_server(postgres, tmp_path_factory):
    """The server of the platform's version, from the environment of tests/ml, with the chart's hosts."""
    python = os.environ.get("MLFLOW_SERVER_PYTHON")
    command = [python] if python else ["uv", "run", "--frozen", "--project", "tests/ml", "python"]
    database = f"mlflow_{os.urandom(4).hex()}"
    with psycopg.connect(make_conninfo(dbname="postgres", **postgres), autocommit=True) as conn:
        conn.execute(f"create database {database}")
    directory, port = tmp_path_factory.mktemp("mlflow"), free_port()
    backend = f"postgresql+psycopg://{postgres['user']}@{postgres['host']}:{postgres['port']}/{database}"
    env = {k: v for k, v in os.environ.items() if k not in ("UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV")}
    env["MLFLOW_SERVER_ALLOWED_HOSTS"] = ",".join(
        [*values("mlflow")["serverAllowedHosts"], f"127.0.0.1:{port}"]
    )
    env |= {"MLFLOW_SERVER_ENABLE_JOB_EXECUTION": "false", "MLFLOW_DISABLE_TELEMETRY": "true"}
    command += ["-m", "mlflow", "server", "--backend-store-uri", backend, "--workers", "1"]
    command += ["--artifacts-destination", str(directory / "artifacts"), "--port", str(port)]
    log = directory / "server.log"
    with log.open("w") as output:
        # Its own process group: `uv run` and the server's workers stop together.
        process = subprocess.Popen(
            command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT, start_new_session=True
        )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 300
        while True:
            assert process.poll() is None and time.monotonic() < deadline, log.read_text()
            try:
                if httpx.get(f"{url}/health", timeout=1, trust_env=False).status_code == 200:
                    break
            except httpx.TransportError:
                time.sleep(0.2)
        yield url
    finally:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=30)


def environment(**extra: str) -> dict:
    here = Path(__file__).parent
    env = {k: v for k, v in os.environ.items() if not k.startswith(("MLFLOW_", "ANALYTICS_TRACE"))}
    return env | {"PYTHONPATH": f"{ROOT}{os.pathsep}{here}"} | extra


def analyse(semantic_url: str, deliver: bool = True, **env: str) -> dict:
    """The result of one analysis. With `deliver`, the process also gets to send its queued traces."""
    command = [sys.executable, str(Path(__file__).with_name("traced_run.py")), semantic_url]
    process = subprocess.Popen(command, env=environment(**env), stdout=subprocess.PIPE, text=True)
    watchdog = threading.Timer(120, process.kill)
    watchdog.start()
    try:
        result = json.loads(process.stdout.readline())
        if deliver:
            assert process.wait(timeout=60) == 0
        return result
    finally:
        watchdog.cancel()
        process.kill()
        process.wait()


def experiment_id(url: str, name: str) -> str:
    reply = httpx.get(
        f"{url}/api/2.0/mlflow/experiments/get-by-name", params={"experiment_name": name}, trust_env=False
    )
    return reply.raise_for_status().json()["experiment"]["experiment_id"]


def stored(url: str, experiment: str) -> list:
    os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
    import mlflow

    mlflow.set_tracking_uri(url)
    try:
        return mlflow.search_traces(locations=[experiment], return_type="list")
    finally:
        mlflow.set_tracking_uri(None)


def test_an_analysis_is_traced_with_its_stages_prompts_tool_calls_and_tokens(mlflow_server, semantic_server):
    result = analyse(semantic_server(), MLFLOW_TRACKING_URI=mlflow_server)
    assert result["gate"] == "publish"
    traces = stored(mlflow_server, experiment_id(mlflow_server, tracing.EXPERIMENT))
    analysis = result["analysis_id"]
    # One trace for each stretch between gates, the scoping agent's calls inside the first.
    assert len(traces) == 3
    assert {t.info.tags["analysis_id"] for t in traces} == {analysis}
    assert {t.info.trace_metadata["mlflow.trace.session"] for t in traces} == {analysis}
    assert {t.info.state.value for t in traces} == {"OK"}
    spans = [span for trace in traces for span in trace.data.spans]
    assert {"scope", "context", "plan", "analyse", "validate", "insight", "propose"} <= {
        s.name for s in spans
    }
    tools = {s.name for s in spans if s.span_type == "TOOL"}
    assert {"list_metrics", "search_context", "query_metric"} <= tools
    calls = [s for s in spans if s.span_type == "CHAT_MODEL"]
    assert len(calls) >= 6 and all(s.attributes["mlflow.chat.tokenUsage"]["total_tokens"] for s in calls)
    assert QUESTION in json.dumps([s.inputs for s in calls])
    assert sum(t.info.token_usage["total_tokens"] for t in traces) == 120 * len(calls)
    # Waiting at a gate is not a failure.
    assert [s.name for s in spans if s.status.status_code != "OK"] == []


def test_content_can_be_left_out_of_the_traces(mlflow_server, semantic_server):
    result = analyse(
        semantic_server(),
        MLFLOW_TRACKING_URI=mlflow_server,
        MLFLOW_EXPERIMENT_NAME="without-content",
        ANALYTICS_TRACE_CONTENT="false",
    )
    traces = stored(mlflow_server, experiment_id(mlflow_server, "without-content"))
    assert result["gate"] == "publish" and len(traces) == 3
    text = "".join(t.to_json() for t in traces)
    for content in (QUESTION, "default_rate", "Cash loans", "GraphInterrupt"):
        assert content not in text
    assert all(t.info.token_usage["total_tokens"] for t in traces)


@pytest.mark.parametrize("content", ["true", "false"], ids=["kept", "left-out"])
def test_a_failed_model_call_is_traced_with_its_message_only_if_content_is_kept(
    mlflow_server, semantic_server, content
):
    name = f"failed-{content}"
    result = analyse(
        semantic_server(),
        MLFLOW_TRACKING_URI=mlflow_server,
        MLFLOW_EXPERIMENT_NAME=name,
        ANALYTICS_TRACE_CONTENT=content,
        TRACED_RUN_ERROR="quoted-in-the-error",
    )
    assert result["error"] == "quoted-in-the-error"
    [trace] = stored(mlflow_server, experiment_id(mlflow_server, name))
    assert trace.info.state.value == "ERROR"
    assert "ERROR" in {s.status.status_code for s in trace.data.spans}
    assert ("quoted-in-the-error" in trace.to_json()) == (content == "true")


def test_without_a_tracking_uri_mlflow_is_not_loaded(semantic_server):
    result = analyse(semantic_server())
    assert result["gate"] == "publish" and not result["mlflow_imported"]


class Stalled(ThreadingHTTPServer):
    """A server that takes requests and never answers, except to look up experiments when told to."""

    daemon_threads = True

    def __init__(self, knows_experiments: bool) -> None:
        self.stalled: list[str] = []
        self.released = threading.Event()
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if knows_experiments and "/mlflow/experiments/" in self.path:
                    experiment = {
                        "experiment_id": "1",
                        "name": tracing.EXPERIMENT,
                        "lifecycle_stage": "active",
                    }
                    body = json.dumps({"experiment": experiment}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                server.stalled.append(self.path)
                server.released.wait(60)
                self.close_connection = True

            do_POST = do_PATCH = do_PUT = do_GET

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)


@pytest.mark.parametrize("knows_experiments", [False, True], ids=["mute", "stalls-on-traces"])
def test_an_mlflow_that_does_not_answer_neither_fails_nor_slows_a_run(semantic_server, knows_experiments):
    server = Stalled(knows_experiments)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}"
        result = analyse(semantic_server(), deliver=False, MLFLOW_TRACKING_URI=url)
    finally:
        server.released.set()
        server.shutdown()
        server.server_close()
    assert server.stalled, "nothing was sent to the server"
    assert result["gate"] == "publish"
    assert result["startup"] < tracing.STARTUP_SECONDS + 2
    # One unanswered request alone takes 10 s.
    assert result["seconds"] < 8


def test_spans_sent_as_the_collector_sends_them_are_stored(mlflow_server):
    config = values("opentelemetry-collector")["config"]
    assert config["service"]["pipelines"]["traces/mlflow"]["exporters"] == ["otlp_http/mlflow"]
    exporter = config["exporters"]["otlp_http/mlflow"]
    request = ExportTraceServiceRequest()
    resource = request.resource_spans.add()
    attribute = resource.resource.attributes.add(key="service.name")
    attribute.value.string_value = "agentgateway"
    began = time.time_ns()
    span = resource.scope_spans.add().spans.add(
        trace_id=os.urandom(16),
        span_id=os.urandom(8),
        name="POST /analytics/v1/chat/completions",
        kind=Span.SPAN_KIND_SERVER,
        start_time_unix_nano=began,
        end_time_unix_nano=began + 1_000_000,
    )
    span.attributes.add(key="gen_ai.operation.name").value.string_value = "chat"
    span.attributes.add(key="gen_ai.usage.input_tokens").value.int_value = 3
    span.attributes.add(key="gen_ai.usage.output_tokens").value.int_value = 2
    span.attributes.add(key="mlflow.traceTag.service").value.string_value = "agentgateway"
    headers = {
        "Host": urlsplit(exporter["endpoint"]).netloc,
        "Content-Type": "application/x-protobuf",
        "Content-Encoding": "gzip",
    }
    body = gzip.compress(request.SerializeToString())
    post = lambda extra: httpx.post(  # noqa: E731
        f"{mlflow_server}/v1/traces", content=body, headers=headers | extra, trust_env=False
    )
    # The experiment header is required, and the server checks the host it is called by.
    assert post({}).status_code >= 400
    assert post(exporter["headers"] | {"Host": "elsewhere:5000"}).status_code == 403
    reply = post(exporter["headers"])
    assert reply.status_code == 200, reply.text
    [trace] = stored(mlflow_server, exporter["headers"]["x-mlflow-experiment-id"])
    assert [s.name for s in trace.data.spans] == ["POST /analytics/v1/chat/completions"]
    assert trace.info.state.value == "OK" and trace.info.tags["service"] == "agentgateway"
    assert trace.info.token_usage["total_tokens"] == 5


def test_the_analytics_agent_and_the_collector_name_what_mlflow_and_the_services_answer_to(mlflow_server):
    kustomization = (INFRA / "kubernetes/agents/kustomization.yaml").read_text()
    [address] = re.findall(r"MLFLOW_TRACKING_URI=(\S+)", kustomization)
    reply = httpx.get(
        f"{mlflow_server}/api/2.0/mlflow/experiments/get",
        params={"experiment_id": "0"},
        headers={"Host": urlsplit(address).netloc},
        trust_env=False,
    )
    assert reply.status_code == 200
    [condition] = values("opentelemetry-collector")["config"]["processors"]["filter/mlflow"]["traces"]["span"]
    sources = "".join(path.read_text() for path in (ROOT / "ai_platform/serving").glob("*.py"))
    services = re.findall(r'setup_tracing\("([\w-]+)"\)', sources)
    assert services and all(f'!= "{name}"' in condition for name in services)
