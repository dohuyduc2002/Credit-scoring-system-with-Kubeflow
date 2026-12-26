"""The platform up to the InferenceService, built once by each component's own CLI in its own venv."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path

import clickhouse_connect
import httpx
import psycopg
import pytest

# Shared fixtures and helpers; pytest registers the imported fixtures here.
from conftest import TOKEN, free_port, model, run_server, start_gateway  # noqa: F401
from psycopg.conninfo import make_conninfo

from tests.agents.test_worker import broker  # noqa: F401
from tests.data_platform.servers import start_clickhouse, start_postgres
from tests.features.servers import redis_server

ROOT = Path(__file__).resolve().parents[2]
for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
    os.environ.pop(name, None)

COMPONENTS = ("DATA", "ML", "SERVING", "FEATURES", "STREAMING", "AGENTS")


def check_tools() -> None:
    """Fail, not skip, before anything is started."""
    missing = [f"{c}_PYTHON" for c in COMPONENTS if not os.environ.get(f"{c}_PYTHON")]
    for variable, binary in (("CLICKHOUSE_BINARY", "clickhouse"), ("AGENTGATEWAY_BIN", "agentgateway")):
        if not (os.environ.get(variable) or shutil.which(binary)):
            missing.append(f"{binary} (or {variable})")
    missing += [name for name in ("redis-server", "java") if not shutil.which(name)]
    if not (shutil.which("pg_ctl") or list(Path("/usr/lib/postgresql").glob("*/bin/pg_ctl"))):
        missing.append("PostgreSQL server binaries")
    if not os.environ.get("KAFKA_HOME"):
        missing.append("KAFKA_HOME")
    if missing:
        pytest.fail(f"missing: {', '.join(missing)}; run tests/integration/test.sh", pytrace=False)


@dataclass
class Platform:
    directory: Path
    env: dict[str, str]
    processes: list[tuple[str, subprocess.Popen]] = field(default_factory=list)
    urls: dict[str, str] = field(default_factory=dict)
    snapshot: Path | None = None

    def run(
        self, component: str, *args: str, cwd: Path | None = None, stdin: str | None = None, **env
    ) -> str:
        """Run `python <args>` in the component's venv and return its standard output."""
        done = subprocess.run(
            [os.environ[f"{component}_PYTHON"], *args],
            cwd=cwd or self.directory,
            env=self.env | env,
            input=stdin,
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        assert done.returncode == 0, (
            f"{component} {' '.join(args)}\n{done.stdout[-3000:]}{done.stderr[-5000:]}"
        )
        return done.stdout

    def log(self, name: str) -> str:
        return (self.directory / f"{name}.log").read_text()[-5000:]

    def start(self, name: str, component: str, *args: str, health: str | None = None, **env) -> None:
        """A long-running process of a component; `health` is polled until it answers 200."""
        with (self.directory / f"{name}.log").open("w") as log:
            process = subprocess.Popen(
                [os.environ[f"{component}_PYTHON"], *args],
                cwd=self.directory,
                env=self.env | env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        self.processes.append((name, process))
        if health:
            self.wait(lambda: httpx.get(health, trust_env=False).status_code == 200, name, 90)

    def wait(self, ready, what: str, seconds: float = 60):
        """Poll until `ready()` is truthy, failing with the log of any process that died."""
        deadline = time.monotonic() + seconds
        while True:
            for name, process in self.processes:
                assert process.poll() is None, f"{name} exited:\n{self.log(name)}"
            try:
                if value := ready():
                    return value
            except (httpx.TransportError, httpx.HTTPStatusError):
                pass
            assert time.monotonic() < deadline, f"timed out waiting for {what}:\n" + "\n".join(
                f"--- {name}\n{self.log(name)}" for name, _ in self.processes
            )
            time.sleep(0.2)

    def stop(self) -> None:
        for _, process in reversed(self.processes):
            process.terminate()
        for _, process in self.processes:
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=30)

    def postgres(self, **overrides) -> str:
        parameters = {
            "host": self.env["APP_DB_HOST"],
            "port": self.env["APP_DB_PORT"],
            "user": self.env["APP_DB_USER"],
            "dbname": self.env["APP_DB_NAME"],
        }
        return make_conninfo(**parameters | overrides)

    def clickhouse(self):
        return clickhouse_connect.get_client(
            host=self.env["CLICKHOUSE_HOST"],
            port=int(self.env["CLICKHOUSE_PORT"]),
            autogenerate_session_id=False,
        )


def warehouse(platform: Platform) -> None:
    """generation -> load -> dbt build -> publish-metrics -> publish-serving -> export-snapshot."""
    landing = platform.directory / "landing"
    ingestion = ("-m", "data_platform.ingestion")
    platform.run("DATA", "-m", "data_platform.generation", "--rows", "3000", "--seed", "7",
                 "--shards", "2", "--out", str(landing))  # fmt: skip
    platform.run("DATA", *ingestion, "init")
    platform.run("DATA", *ingestion, "load", "--source", str(landing), "--batch-id", "main")
    platform.run("DATA", *ingestion, "load", "--source", str(landing / "late"), "--batch-id", "late")
    dbt = Path(os.environ["DATA_PYTHON"]).with_name("dbt")
    done = subprocess.run(
        [dbt, "build", "--profiles-dir", "."],
        cwd=ROOT / "data_platform/dbt",
        env=platform.env
        | {
            "DBT_TARGET_PATH": str(platform.directory / "dbt-target"),
            "DBT_LOG_PATH": str(platform.directory / "dbt-logs"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stdout[-5000:]
    platform.run("DATA", *ingestion, "publish-metrics")
    platform.run("DATA", *ingestion, "publish-serving")
    exported = json.loads(
        platform.run("DATA", *ingestion, "export-snapshot", "--dest", str(platform.directory / "snapshots"))
    )
    platform.snapshot = Path(exported["location"])


def champion(platform: Platform) -> None:
    platform.run("ML", "-m", "ai_platform.ml.training", "--snapshot-uri", str(platform.snapshot),
                 "--trials", "1")  # fmt: skip
    platform.run("ML", "-m", "ai_platform.ml.tracking", "promote")


def online(platform: Platform) -> None:
    """Feast apply + materialize (loan history), both feature servers, the predictor and the transformer."""
    platform.run("FEATURES", "-m", "ai_platform.features", "apply")
    platform.run("FEATURES", "-m", "ai_platform.features", "materialize")
    ports = {name: free_port() for name in ("feast-server", "feast-push", "predictor", "transformer")}
    platform.urls = {name: f"http://127.0.0.1:{port}" for name, port in ports.items()}
    for name, role in (("feast-server", "read"), ("feast-push", "push")):
        platform.start(name, "FEATURES", "-m", "ai_platform.features", "serve", "--role", role,
                       "--host", "127.0.0.1", "--port", str(ports[name]),
                       health=f"{platform.urls[name]}/health")  # fmt: skip
    platform.start("predictor", "SERVING", "-m", "ai_platform.serving", "--model_name=credit-scorer",
                   "--model_uri=models:/credit-underwriting@champion", f"--http_port={ports['predictor']}",
                   health=f"{platform.urls['predictor']}/v2/models/credit-scorer/ready")  # fmt: skip
    platform.start("transformer", "SERVING", "-m", "ai_platform.serving.transformer",
                   "--model_name=credit-scorer", f"--predictor_host=127.0.0.1:{ports['predictor']}",
                   "--predictor_request_timeout_seconds=30", f"--http_port={ports['transformer']}",
                   health=f"{platform.urls['transformer']}/v1/models/credit-scorer",
                   FEAST_SERVER_URL=platform.urls["feast-server"], FEATURE_TIMEOUT_SECONDS="10")  # fmt: skip


@pytest.fixture(scope="session")
def platform(tmp_path_factory) -> Iterator[Platform]:
    check_tools()
    directory = tmp_path_factory.mktemp("platform")
    with ExitStack() as stack, pytest.MonkeyPatch.context() as patch:
        env = dict(os.environ)
        for server in (start_clickhouse, start_postgres):
            generator = server()
            env |= next(generator)
            stack.callback(next, generator, None)
        env |= stack.enter_context(redis_server())
        env |= {
            "PYTHONPATH": str(ROOT),
            "FEAST_USAGE": "False",
            "MLFLOW_DISABLE_TELEMETRY": "true",
            "MLFLOW_TRACKING_URI": f"sqlite:///{directory}/mlflow.db",
            "EMBEDDINGS_BACKEND": "hashing",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        }
        patch.setenv("NO_PROXY", env["NO_PROXY"])
        state = Platform(directory, env)
        stack.callback(state.stop)
        with psycopg.connect(state.postgres(), autocommit=True) as connection:
            connection.execute("CREATE SCHEMA feast")  # 10-databases.sh does this in the cluster
        warehouse(state)
        champion(state)
        online(state)
        yield state
