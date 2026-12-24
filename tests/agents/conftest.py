"""Throwaway PostgreSQL with pgvector, a fake Credit API and the MCP servers on real sockets."""

import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg
import pytest
import uvicorn
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from psycopg.conninfo import make_conninfo

from ai_platform.agents import credit_mcp, insights_mcp
from ai_platform.agents.credit_api import CreditApi
from ai_platform.agents.db import Database
from ai_platform.agents.rag.chunking import load_corpus
from ai_platform.agents.rag.embeddings import HashingEmbedder
from ai_platform.agents.rag.store import ingest
from ai_platform.agents.server import build_app

TOKEN = "test-token-0123456789"

SPANS = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(SPANS))
trace.set_tracer_provider(_provider)

# Tables come from the ingestion DDL, so the tools are tested against the schema the platform creates.
INGESTION_SQL = Path(__file__).resolve().parents[2] / "data_platform/ingestion/sql"
WAREHOUSE_SQL = (
    "create schema ops; create schema gold;"
    + "".join((INGESTION_SQL / name).read_text() for name in ("003_ops.sql", "004_gold_metric_daily.sql"))
    + """
insert into ops.drift_reports (report_id, window_start, window_end, model_version, feature, psi, drifted,
    created_at)
select w.id, w.s, w.e, '3', f.feature, f.psi, f.psi >= 0.2, w.e
from (values (gen_random_uuid(), timestamptz '2025-01-01', timestamptz '2025-02-01'),
             (gen_random_uuid(), timestamptz '2025-02-01', timestamptz '2025-03-01')) w(id, s, e),
     (values ('amt_credit', 0.05), ('ext_source_2', 0.31)) f(feature, psi);
insert into gold.metric_daily values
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
    bin_dir = Path(os.environ.get("PG_BIN", "/usr/lib/postgresql/16/bin"))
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
def warehouse(make_database) -> str:
    conninfo = make_database()
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(WAREHOUSE_SQL)
        ingest(conn, HashingEmbedder(), load_corpus())
    return conninfo


class FakeCreditApi:
    """Answers the two Credit API routes the tools use; tests change `status` and `probability`."""

    def __init__(self) -> None:
        self.probability = "0.1234567890123456789"
        self.status = 200
        self.requests: list[tuple[str, str, dict]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                sk_id = int(self.path.rsplit("/", 1)[1])
                features = {
                    "amt_credit": 450000.0,
                    "code_gender": "F",
                    "name_family_status": "Married",
                    "own_car_age": None,
                    "name_contract_type": "Cash loans",
                }
                body = {
                    "sk_id_curr": sk_id,
                    "event_timestamp": "2025-01-05T00:00:00+00:00",
                    "features": features,
                }
                self._reply(sk_id, json.dumps(body))

            def do_POST(self):
                sk_id = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["sk_id_curr"]
                # The probability is spliced in as literal text to check that no digit is lost on the way.
                item = {
                    "request_id": "7f0c",
                    "sk_id_curr": sk_id,
                    "decision": "approve",
                    "model_name": "credit-underwriting",
                    "model_version": "3",
                }
                prediction = f'{json.dumps(item)[:-1]}, "probability_default": {fake.probability}}}'
                self._reply(sk_id, f'{{"predictions": [{prediction}]}}')

            def _reply(self, sk_id, body):
                fake.requests.append((self.command, self.path, dict(self.headers)))
                status = 404 if sk_id == 404404 else fake.status
                if status != 200:
                    body = json.dumps({"detail": "internal-secret at db-host:5432"})
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body.encode())

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def credit_api():
    fake = FakeCreditApi()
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
def servers(warehouse, credit_api, run_server):
    """Both MCP servers over HTTP, connected read-only to the test warehouse."""
    database = Database(make_conninfo(warehouse, options="-c default_transaction_read_only=on"))
    embedder = HashingEmbedder()
    credit = credit_mcp.build_server(database, CreditApi(credit_api.url), embedder, embedder.min_similarity)
    insights = insights_mcp.build_server(database)
    yield {
        "credit-mcp": run_server(build_app(credit, TOKEN, database.ping)),
        "insights-mcp": run_server(build_app(insights, TOKEN, database.ping)),
    }
    database.close()
