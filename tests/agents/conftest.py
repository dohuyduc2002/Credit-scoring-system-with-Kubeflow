"""Throwaway PostgreSQL with pgvector, a fake scorer and Feast server, and the MCP servers on real
sockets."""

import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc
import httpx
import psycopg
import pytest
import uvicorn
import yaml
from mcp.server.mcpserver import MCPServer
from opentelemetry import trace
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
from opentelemetry.proto.collector.trace.v1.trace_service_pb2_grpc import (
    TraceServiceServicer,
    add_TraceServiceServicer_to_server,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from psycopg.conninfo import make_conninfo

from ai_platform.agents import credit_mcp, insights_mcp
from ai_platform.agents.db import Database
from ai_platform.agents.evals.scripted import ScriptedModel
from ai_platform.agents.rag.chunking import load_corpus
from ai_platform.agents.rag.embeddings import HashingEmbedder
from ai_platform.agents.rag.store import ingest
from ai_platform.agents.review.a2a import A2AClient
from ai_platform.agents.review.config import prompt_revision
from ai_platform.agents.review.evidence import EvidenceSource
from ai_platform.agents.review.service import ReviewService
from ai_platform.agents.review.store import ReviewStore
from ai_platform.agents.server import add_tool, build_app
from ai_platform.agents.serving_client import FeatureServer, Scorer
from ai_platform.features import names
from fake_agent import PATH, Agent, agent_app
from llm_gateway import VIRTUAL_KEYS, start_bifrost

TOKEN = "test-token-0123456789"

SPANS = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(SPANS))
trace.set_tracer_provider(_provider)

# Tables come from the ingestion DDL, so the tools are tested against the schema the platform creates.
INGESTION_SQL = Path(__file__).resolve().parents[2] / "data_platform/ingestion/sql/app_db"
APP_DB_SQL = (
    "".join(path.read_text() for path in sorted(INGESTION_SQL.glob("*.sql")))
    + """
insert into ops.drift_reports (report_id, window_start, window_end, model_version, feature, psi, drifted,
    created_at)
select w.id, w.s, w.e, '3', f.feature, f.psi, f.psi >= 0.2, w.e
from (values (gen_random_uuid(), timestamptz '2025-01-01', timestamptz '2025-02-01'),
             (gen_random_uuid(), timestamptz '2025-02-01', timestamptz '2025-03-01')) w(id, s, e),
     (values ('amt_credit', 0.05), ('ext_source_2', 0.31)) f(feature, psi);
insert into serving.metric_daily values
    ('approval_rate', '2025-01-01', 'all', 'all', 0.71, now()),
    ('approval_rate', '2025-01-02', 'all', 'all', 0.73, now()),
    ('approval_rate', '2025-01-03', 'all', 'all', 0.69, now());
"""
)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="session")
def postgres():
    """A private cluster. PostgreSQL refuses to run as root, so root delegates to the postgres user."""
    installed = sorted(Path("/usr/lib/postgresql").glob("*/bin"), key=lambda p: int(p.parent.name))
    bin_dir = Path(os.environ.get("PG_BIN") or next(reversed(installed), "/usr/lib/postgresql"))
    if not (bin_dir / "initdb").exists():
        pytest.fail(f"no PostgreSQL binaries in {bin_dir}; set PG_BIN")
    base = Path(tempfile.mkdtemp(prefix="agents-pg-", dir="/var/tmp"))
    as_user = []
    if os.geteuid() == 0:
        shutil.chown(base, "postgres")
        as_user = ["runuser", "-u", "postgres", "--"]
    port = free_port()

    def run(*args):
        subprocess.run([*as_user, *map(str, args)], check=True, capture_output=True)

    data = base / "data"
    run(bin_dir / "initdb", "-D", data, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C.UTF-8")
    options = f"-p {port} -k {base} -c listen_addresses=127.0.0.1 -c fsync=off"
    run(bin_dir / "pg_ctl", "-D", data, "-o", options, "-l", base / "log", "-w", "start")
    try:
        yield {"host": "127.0.0.1", "port": port, "user": "postgres"}
    finally:
        run(bin_dir / "pg_ctl", "-D", data, "-m", "immediate", "stop")
        shutil.rmtree(base, ignore_errors=True)


@pytest.fixture
def make_database(postgres):
    """Create an empty database and return its connection string."""
    created: list[str] = []

    def create() -> str:
        name = f"t{os.urandom(6).hex()}"
        with psycopg.connect(make_conninfo(dbname="postgres", **postgres), autocommit=True) as conn:
            conn.execute(f"create database {name}")
        created.append(name)
        return make_conninfo(dbname=name, **postgres)

    yield create
    with psycopg.connect(make_conninfo(dbname="postgres", **postgres), autocommit=True) as conn:
        for name in created:
            conn.execute(f"drop database {name} with (force)")


@pytest.fixture
def app_db(make_database) -> str:
    conninfo = make_database()
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(APP_DB_SQL)
        ingest(conn, HashingEmbedder(), load_corpus())
    return conninfo


class FakeServing:
    """The credit-scorer InferenceService and the Feast server on one port; tests change what they say."""

    def __init__(self) -> None:
        self.probability = "0.1234567890123456789"
        self.amt_credit = 450000.0
        self.status = 200
        # The applicant's bureau row: missing for the first `bureau_pending` lookups, then there, with
        # this overdue sum.
        self.bureau_overdue = 0.0
        self.bureau_pending = 0
        self.requests: list[tuple[str, str, dict]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.requests.append((self.command, self.path, dict(self.headers)))
                if self.path == "/get-online-features":
                    self._reply(fake.status, json.dumps(fake.online(body["entities"]["sk_id_curr"][0])))
                elif body["instances"] == [{"sk_id_curr": 404404}]:
                    self._reply(400, json.dumps({"error": "instances[0]: unknown applicant"}))
                else:
                    self._reply(fake.status, fake.predictions(body["instances"][0]["sk_id_curr"]))

            def _reply(self, status, text):
                if status >= 500:
                    text = json.dumps({"error": "internal-secret at db-host:5432"})
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(text.encode())

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def predictions(self, sk_id: int) -> str:
        # The probability is spliced in as literal text to check that no digit is lost on the way.
        item = {
            "request_id": "7f0c",
            "sk_id_curr": sk_id,
            "decision": "approve",
            "model_name": "credit-underwriting",
            "model_version": "3",
        }
        prediction = f'{json.dumps(item)[:-1]}, "probability_default": {self.probability}}}'
        return f'{{"predictions": [{prediction}]}}'

    def online(self, sk_id: int) -> dict:
        """A /get-online-features answer: an application, a bureau row, no earlier loans."""
        rows = {
            names.APPLICATION_VIEW: {
                "amt_credit": self.amt_credit,
                "code_gender": "F",
                "name_family_status": "Married",
                "name_contract_type": "Cash loans",
            }
        }
        if self.bureau_pending <= 0:
            rows[names.BUREAU_VIEW] = {"bureau_loan_count": 2.0, "bureau_overdue_sum": self.bureau_overdue}
        self.bureau_pending -= 1
        if sk_id == 404404:
            rows = {}
        columns = {"sk_id_curr": (sk_id, "1970-01-01T00:00:00Z")}
        for view, features in names.VIEWS.items():
            stamp = "2025-01-05T00:00:00Z" if view in rows else "1970-01-01T00:00:00Z"
            for name in features:
                columns[f"{view}__{name}"] = (rows.get(view, {}).get(name), stamp)
        return {
            "metadata": {"feature_names": list(columns)},
            "results": [{"values": [v], "event_timestamps": [t]} for v, t in columns.values()],
        }


@pytest.fixture
def serving():
    fake = FakeServing()
    yield fake
    fake.server.shutdown()
    fake.server.server_close()


@pytest.fixture
def run_server():
    """Serve an ASGI app with uvicorn in a thread and return its base URL."""
    running: list[tuple[uvicorn.Server, threading.Thread]] = []

    def start(app) -> str:
        port = free_port()
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not server.started:
            assert thread.is_alive() and time.monotonic() < deadline, "server did not start"
            time.sleep(0.02)
        running.append((server, thread))
        return f"http://127.0.0.1:{port}"

    yield start
    for server, thread in running:
        server.should_exit = True
        thread.join(timeout=10)


@pytest.fixture
def servers(app_db, serving, run_server):
    """Both MCP servers over HTTP, connected read-only to the test database."""
    database = Database(make_conninfo(app_db, options="-c default_transaction_read_only=on"))
    embedder = HashingEmbedder()
    clients = Scorer(serving.url), FeatureServer(serving.url)
    credit = credit_mcp.build_server(database, *clients, embedder, embedder.min_similarity)
    insights = insights_mcp.build_server(database)
    yield {
        "credit-mcp": run_server(build_app(credit, TOKEN, database.ping)),
        "insights-mcp": run_server(build_app(insights, TOKEN, database.ping)),
    }
    database.close()


PROMPTS = Path(__file__).resolve().parents[2] / "infra/kubernetes/agents/prompts"
GATEWAY_CONFIG = Path(__file__).resolve().parents[2] / "infra/kubernetes/agent-gateway/config.yaml"
CALLERS = (
    "COORDINATOR",
    "RISK_ANALYST",
    "POLICY_SPECIALIST",
    "MONITORING_SPECIALIST",
    "REVIEW_SERVICE",
    "ANALYTICS_AGENT",
)
KEYS = {name: f"gateway-key-{name.lower()}-0123456789" for name in CALLERS}


class Collector(TraceServiceServicer):
    """OTLP/gRPC receiver that keeps the exported span names."""

    def __init__(self) -> None:
        self.spans: list[str] = []
        self.server = grpc.server(ThreadPoolExecutor(max_workers=2))
        add_TraceServiceServicer_to_server(self, self.server)
        self.url = f"http://127.0.0.1:{self.server.add_insecure_port('127.0.0.1:0')}"
        self.server.start()

    def Export(self, request, context):
        for resource in request.resource_spans:
            for scope in resource.scope_spans:
                self.spans += [span.name for span in scope.spans]
        return ExportTraceServiceResponse()


@dataclass
class Gateway:
    url: str
    stats_url: str
    keys: dict[str, str]
    collector: Collector
    log: Path
    # The external API behind Bifrost; `model` is the self-hosted one.
    external: ScriptedModel
    bifrost_url: str

    def mcp(self, route: str) -> str:
        return f"{self.url}/mcp/{route}"


@pytest.fixture
def model():
    scripted = ScriptedModel()
    yield scripted
    scripted.close()


def semantic_stub() -> MCPServer:
    """The tools of semantic-mcp (contract), without a warehouse: the gateway's rules are under test."""
    server = MCPServer("semantic-mcp")
    for name in ("list_metrics", "query_metric", "metric_lineage", "search_context"):

        def tool(name: str = name) -> dict:
            return {"tool": name}

        tool.__name__ = name
        add_tool(server, tool, name)
    return server


@pytest.fixture
def start_gateway(servers, model, run_server, tmp_path):
    """Run the released agentgateway binary with the deployed configuration.

    Model calls go on to the released Bifrost binary with its deployed configuration, then to `model`
    (self-hosted) or `gateway.external`. `edit` changes the parsed configuration (to shrink limits);
    `env` overrides upstreams and timeouts; `bifrost` passes arguments to start_bifrost.
    """
    binary = os.environ.get("AGENTGATEWAY_BIN") or shutil.which("agentgateway")
    if not binary:
        pytest.fail(
            "set AGENTGATEWAY_BIN to the agentgateway 1.8.1 release binary (see tests/agents/README.md)"
        )
    started: list[tuple[subprocess.Popen, Collector]] = []
    llm_gateways: list[tuple[subprocess.Popen, ScriptedModel]] = []

    def start(edit=None, bifrost=None, **env) -> Gateway:
        path = GATEWAY_CONFIG
        if edit:
            config = yaml.safe_load(path.read_text())
            edit(config)
            path = tmp_path / "gateway.yaml"
            path.write_text(yaml.safe_dump(config, sort_keys=False))
        external = ScriptedModel()
        llm_process, llm_url = start_bifrost(
            tmp_path / f"bifrost-{len(llm_gateways)}", free_port(), model.url, external.url, **(bifrost or {})
        )
        llm_gateways.append((llm_process, external))
        collector = Collector()
        port, stats, readiness, admin = (free_port() for _ in range(4))
        environment = {
            "PATH": os.environ["PATH"],
            "GATEWAY_PORT": str(port),
            "STATS_PORT": str(stats),
            "READINESS_PORT": str(readiness),
            "ADMIN_PORT": str(admin),
            "OTLP_HOST": collector.url.removeprefix("http://"),
            "SESSION_KEY": "0123456789abcdef" * 4,
            "OTEL_BSP_SCHEDULE_DELAY": "200",
            "LLM_HOST": llm_url.removeprefix("http://"),
            "LLM_TIMEOUT": "20s",
            "ANALYTICS_LLM_TIMEOUT": "20s",
            "SEMANTIC_MCP_URL": f"{run_server(build_app(semantic_stub(), TOKEN, lambda: None))}/mcp",
            "SEMANTIC_MCP_TOKEN": TOKEN,
            **VIRTUAL_KEYS,
            "MCP_TIMEOUT": "10s",
            "CREDIT_MCP_URL": f"{servers['credit-mcp']}/mcp",
            "INSIGHTS_MCP_URL": f"{servers['insights-mcp']}/mcp",
            "CREDIT_MCP_TOKEN": TOKEN,
            "INSIGHTS_MCP_TOKEN": TOKEN,
            **{f"AGW_KEY_{name}": key for name, key in KEYS.items()},
            **env,
        }
        log = tmp_path / f"gateway-{port}.log"
        with log.open("w") as output:
            process = subprocess.Popen(
                [binary, "-f", str(path)], env=environment, stdout=output, stderr=subprocess.STDOUT
            )
        started.append((process, collector))
        deadline = time.monotonic() + 10
        while True:
            assert process.poll() is None and time.monotonic() < deadline, log.read_text()
            try:
                if httpx.get(f"http://127.0.0.1:{readiness}/healthz/ready", timeout=1).status_code == 200:
                    break
            except httpx.TransportError:
                time.sleep(0.05)
        url, stats_url = f"http://127.0.0.1:{port}", f"http://127.0.0.1:{stats}"
        return Gateway(url, stats_url, KEYS, collector, log, external, llm_url)

    yield start
    for process, collector in started:
        process.terminate()
        process.wait(timeout=20)
        collector.server.stop(None)
    for process, external in llm_gateways:
        process.terminate()
        process.wait(timeout=30)
        external.close()


@pytest.fixture
def gateway(start_gateway) -> Gateway:
    return start_gateway()


@pytest.fixture
def agent(gateway, monkeypatch):
    for name, key in gateway.keys.items():
        monkeypatch.setenv(f"AGW_KEY_{name}", key)
    return Agent(gateway.url, PROMPTS)


@pytest.fixture
def review_db(app_db):
    """The application database, reached with only the reviewer role's rights."""
    with psycopg.connect(app_db, autocommit=True) as conn:
        conn.execute(
            (Path(__file__).resolve().parents[2] / "ai_platform/agents/review/writer_role.sql").read_text()
        )
    return psycopg.conninfo.make_conninfo(app_db, options="-c role=credit_agents_reviewer")


@pytest.fixture
def service(review_db, gateway, agent, run_server):
    store = ReviewStore(review_db)
    yield ReviewService(
        store,
        EvidenceSource(gateway.mcp("credit"), gateway.keys["REVIEW_SERVICE"], fresh_delay=0.05),
        A2AClient(run_server(agent_app(agent)) + PATH, "credit-review", timeout=15, backoff=0.1),
        prompt_revision(PROMPTS),
        "Qwen/Qwen3-0.6B",
    )
    store.pool.close()
