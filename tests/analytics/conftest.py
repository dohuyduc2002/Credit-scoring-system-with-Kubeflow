"""Temporary PostgreSQL, a fake semantic MCP server on a real socket, a scripted model, a fake publisher."""

import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import httpx
import psycopg
import pytest
from langgraph.checkpoint.memory import InMemorySaver
from psycopg.conninfo import make_conninfo

from ai_platform.analytics.evals.scripted import ScriptedModel
from ai_platform.analytics.graph import build
from ai_platform.analytics.semantic import SemanticLayer

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "test-token-0123456789"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="session")
def semantic_server():
    """Start the fake with the agents' interpreter, so the real mcp 2.x server meets the 1.x adapter."""
    python = os.environ.get("MCP_SERVER_PYTHON")
    command = [python] if python else ["uv", "run", "--frozen", "--project", "ai_platform/agents", "python"]
    env = {k: v for k, v in os.environ.items() if k not in ("UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV")}
    env["PYTHONPATH"] = str(ROOT)
    started: dict[tuple, tuple[subprocess.Popen, str]] = {}

    def start(*flags: str) -> str:
        if flags not in started:
            port = free_port()
            script = str(Path(__file__).with_name("fake_semantic.py"))
            process = subprocess.Popen([*command, script, str(port), *flags], cwd=ROOT, env=env)
            url = f"http://127.0.0.1:{port}"
            deadline = time.monotonic() + 120
            while True:
                assert process.poll() is None and time.monotonic() < deadline, "fake MCP server did not start"
                try:
                    if httpx.get(f"{url}/healthz", timeout=1).status_code == 200:
                        break
                except httpx.TransportError:
                    time.sleep(0.1)
            started[flags] = (process, f"{url}/mcp")
        return started[flags][1]

    yield start
    for process, _ in started.values():
        process.terminate()
        process.wait(timeout=20)


@pytest.fixture
def semantic(semantic_server) -> SemanticLayer:
    return SemanticLayer(semantic_server(), TOKEN)


class FakePublisher:
    def __init__(self) -> None:
        self.specs: list[dict] = []

    def publish(self, spec: dict) -> dict:
        self.specs.append(spec)
        return {"dashboard_id": 7, "url": "http://metabase.test/dashboard/7"}


@pytest.fixture
def publisher() -> FakePublisher:
    return FakePublisher()


@pytest.fixture
def model() -> ScriptedModel:
    return ScriptedModel(rules={}, calls=[], tool_names=set())


class Run:
    """One analysis driven through the graph with an in-memory checkpointer."""

    def __init__(self, workflow, graph, question: str) -> None:
        self.workflow, self.graph = workflow, graph
        self.id = str(uuid.uuid4())
        self.config = workflow.config(self.id)
        self.graph.invoke({"analysis_id": self.id, "question": question, "decisions": []}, self.config)

    @property
    def state(self) -> dict:
        return self.graph.get_state(self.config).values

    @property
    def gate(self) -> dict | None:
        from ai_platform.analytics.graph import pending_gate

        return pending_gate(self.graph.get_state(self.config))

    def decide(self, decision: str = "approve", comment: str | None = None, ref: str | None = None):
        from langgraph.types import Command

        answer = {"decision": decision, "comment": comment, "ref": ref or self.gate["ref"]}
        answer |= {"by": "alice", "at": "2026-01-01T00:00:00+00:00"}
        self.graph.invoke(Command(resume=answer), self.config)
        return self

    def to(self, name: str):
        """Approve every gate before `name`."""
        while self.gate and self.gate["gate"] != name:
            self.decide()
        assert self.gate and self.gate["gate"] == name, self.state.get("stop_reason")
        return self


@pytest.fixture
def start(model, semantic, publisher):
    def run(question="Why did the default rate change last month?", layer=None, policy=None) -> Run:
        workflow, graph = build(model, layer or semantic, publisher, InMemorySaver(), policy)
        return Run(workflow, graph, question)

    return run


@pytest.fixture(scope="session")
def postgres():
    """A private cluster. PostgreSQL refuses to run as root, so root delegates to the postgres user."""
    installed = sorted(Path("/usr/lib/postgresql").glob("*/bin"), key=lambda p: int(p.parent.name))
    bin_dir = Path(os.environ.get("PG_BIN") or next(reversed(installed), "/usr/lib/postgresql"))
    if not (bin_dir / "initdb").exists():
        pytest.fail(f"no PostgreSQL binaries in {bin_dir}; set PG_BIN")
    base = Path(tempfile.mkdtemp(prefix="analytics-pg-", dir="/var/tmp"))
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
def app_db(postgres):
    """A database with schema.sql applied, reached through a login that holds only its role."""
    name = f"t{os.urandom(6).hex()}"
    admin = make_conninfo(dbname="postgres", **postgres)
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"create database {name}")
    with psycopg.connect(make_conninfo(dbname=name, **postgres), autocommit=True) as conn:
        conn.execute((ROOT / "ai_platform/analytics/schema.sql").read_text())
        conn.execute(f"create role {name}_login login")
        conn.execute(f"grant credit_analytics to {name}_login")
    yield make_conninfo(dbname=name, **(postgres | {"user": f"{name}_login"}))
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"drop database {name} with (force)")
