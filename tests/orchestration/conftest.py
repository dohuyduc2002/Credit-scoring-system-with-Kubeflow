"""Airflow test environment. Run everything with data_platform/orchestration/test.sh.

The DAG tests use the component venvs (data, agents, ml, features), a PostgreSQL server
installation, a ClickHouse binary and redis-server.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "data_platform/orchestration/airflow/dags"
DBT_DIR = ROOT / "data_platform/dbt"
DATA_PYTHON = os.environ.get("DATA_PYTHON") or str(ROOT / "data_platform/.venv/bin/python")
AGENTS_PYTHON = os.environ.get("AGENTS_PYTHON") or str(ROOT / "ai_platform/agents/.venv/bin/python")
ML_PYTHON = os.environ.get("ML_PYTHON") or str(ROOT / "ai_platform/ml/.venv/bin/python")
FEATURES_PYTHON = os.environ.get("FEATURES_PYTHON") or str(
    ROOT / "ai_platform/features/.venv/bin/python"
)
TMP = Path(tempfile.mkdtemp(prefix="orchestration-tests-"))
MANIFEST = TMP / "dbt-target/manifest.json"

# Airflow reads its configuration at import time, so this precedes every airflow import.
os.environ.update(
    AIRFLOW_HOME=str(TMP / "airflow"),
    AIRFLOW__CORE__LOAD_EXAMPLES="False",
    SCARF_ANALYTICS="false",  # no usage pings from Airflow or Cosmos
    DO_NOT_TRACK="1",
    AIRFLOW__CORE__DAGS_FOLDER=str(DAGS),
    DATA_PYTHON=DATA_PYTHON,
    AGENTS_PYTHON=AGENTS_PYTHON,
    FEATURES_PYTHON=FEATURES_PYTHON,
    FEAST_USAGE="False",
    DBT_EXECUTABLE=str(Path(DATA_PYTHON).with_name("dbt")),
    DBT_MANIFEST_PATH=str(MANIFEST),
)
sys.path.insert(0, str(DAGS))

subprocess.run(
    [os.environ["DBT_EXECUTABLE"], "parse", "--quiet", "--target-path", str(MANIFEST.parent)],
    cwd=DBT_DIR,
    env={**os.environ, "DBT_PROFILES_DIR": str(DBT_DIR), "DBT_LOG_PATH": str(TMP / "dbt-logs")},
    check=True,
)


@pytest.fixture(scope="session")
def dagbag():
    from airflow.dag_processing.dagbag import BundleDagBag

    return BundleDagBag(DAGS, bundle_path=DAGS)


@pytest.fixture(scope="session")
def airflow_db() -> None:
    from airflow.utils.db import initdb

    initdb()


def _pg_binary(name: str) -> str:
    found = shutil.which(name)
    if found:
        return found
    candidates = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"))
    if not candidates:
        raise RuntimeError(f"PostgreSQL is required for these tests: {name} not found")
    return str(candidates[-1])


def _free_port() -> str:
    """Any free port, so concurrent runs do not collide."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return str(probe.getsockname()[1])


@pytest.fixture(scope="session")
def app_db() -> Iterator[dict[str, str]]:
    """A throwaway PostgreSQL cluster holding an empty `credit` application database."""
    home = Path(tempfile.mkdtemp(prefix="orchestration-pg-", dir="/var/tmp"))
    # initdb refuses to run as root.
    prefix = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []
    if prefix:
        shutil.chown(home, "postgres")
    port = _free_port()
    pg_ctl = [*prefix, _pg_binary("pg_ctl"), "-D", str(home / "data")]
    initdb = [*prefix, _pg_binary("initdb"), "-D", str(home / "data")]
    try:
        subprocess.run(
            [*initdb, "-U", "postgres", "-A", "trust", "-E", "UTF8"],
            check=True,
            capture_output=True,
        )
        options = f"-p {port} -k {home} -c listen_addresses=127.0.0.1"
        subprocess.run([*pg_ctl, "-o", options, "-l", str(home / "log"), "-w", "start"], check=True)
        connection = ["-h", "127.0.0.1", "-p", port, "-U", "postgres"]
        subprocess.run([_pg_binary("createdb"), *connection, "credit"], check=True)
        # The Feast registry lives in this schema; the compose stack creates it in init.sql.
        psql = [_pg_binary("psql"), *connection, "-d", "credit", "-c", "CREATE SCHEMA feast"]
        subprocess.run(psql, check=True, capture_output=True)
        yield {
            "APP_DB_HOST": "127.0.0.1",
            "APP_DB_PORT": port,
            "APP_DB_USER": "postgres",
            "APP_DB_PASSWORD": "unused-with-trust-auth",
            "APP_DB_NAME": "credit",
        }
    finally:
        subprocess.run([*pg_ctl, "-m", "immediate", "stop"], check=False, capture_output=True)
        shutil.rmtree(home, ignore_errors=True)


@pytest.fixture(scope="session")
def clickhouse() -> Iterator[dict[str, str]]:
    """A throwaway ClickHouse server (CLICKHOUSE_BIN, or `clickhouse` on PATH)."""
    binary = os.environ.get("CLICKHOUSE_BIN") or shutil.which("clickhouse")
    if not binary:
        raise RuntimeError("set CLICKHOUSE_BIN to a ClickHouse binary (see versions.yaml)")
    home = Path(tempfile.mkdtemp(prefix="orchestration-ch-", dir="/var/tmp"))
    http, native = _free_port(), _free_port()
    (home / "data").mkdir()
    log = (home / "server.log").open("w")
    server = subprocess.Popen(
        [binary, "server", "--", f"--path={home}/data/", "--listen_host=127.0.0.1"]
        + [f"--http_port={http}", f"--tcp_port={native}", "--mysql_port=", "--postgresql_port="]
        + [f"--interserver_http_port={_free_port()}"],
        cwd=home,
        stdout=log,
        stderr=log,
    )
    try:
        for _ in range(300):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{http}/ping", timeout=1)
                break
            except OSError:
                if server.poll() is not None:
                    raise RuntimeError((home / "server.log").read_text()[-2000:]) from None
                time.sleep(0.2)
        else:
            raise RuntimeError("ClickHouse did not start")
        yield {
            "CLICKHOUSE_HOST": "127.0.0.1",
            "CLICKHOUSE_PORT": http,
            "CLICKHOUSE_USER": "default",
            "CLICKHOUSE_PASSWORD": "",
        }
    finally:
        server.terminate()
        server.wait(timeout=60)
        log.close()
        shutil.rmtree(home, ignore_errors=True)


@pytest.fixture(scope="session")
def online_store() -> Iterator[dict[str, str]]:
    """A throwaway, non-persistent Redis server."""
    home = tempfile.mkdtemp(prefix="orchestration-redis-", dir="/var/tmp")
    port = _free_port()
    server = subprocess.Popen(
        ["redis-server", "--port", port, "--bind", "127.0.0.1", "--save", "", "--dir", home],
        stdout=subprocess.DEVNULL,
    )
    try:
        yield {"FEAST_REDIS_URL": f"redis://127.0.0.1:{port}/0"}
    finally:
        server.terminate()
        server.wait(timeout=30)
        shutil.rmtree(home, ignore_errors=True)


@pytest.fixture(scope="session")
def warehouse(clickhouse, app_db, online_store) -> dict[str, str]:
    """Environment of a data task: warehouse, application database and online store."""
    return clickhouse | app_db | online_store
