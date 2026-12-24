"""Fixtures: generated landing data and a throwaway PostgreSQL warehouse built with dbt."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import psycopg

from data_platform.generation.config import GeneratorConfig
from data_platform.generation.writer import generate

CONFIG = GeneratorConfig(rows=600, seed=7, shards=3, duplicate_rate=0.02, late_rate=0.05,
                         future_rate=0.05)  # fmt: skip


def _binary(name: str) -> str | None:
    found = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"))
    return shutil.which(name) or (str(found[-1]) if found else None)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _start_server() -> Iterator[dict[str, str]]:
    initdb, pg_ctl = _binary("initdb"), _binary("pg_ctl")
    if not initdb or not pg_ctl:
        pytest.skip("no WAREHOUSE_HOST and no PostgreSQL server binaries")
    # PostgreSQL refuses to run as root, so hand the data directory to the postgres user.
    as_user = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []
    directory = tempfile.mkdtemp(prefix="pg-test-", dir="/var/tmp")
    if as_user:
        shutil.chown(directory, "postgres")
    data, port = f"{directory}/data", _free_port()
    subprocess.run(
        [*as_user, initdb, "-D", data, "-A", "trust", "-U", "postgres", "-E", "UTF8",
         "--no-locale"],
        check=True, capture_output=True,
    )  # fmt: skip
    subprocess.run(
        [*as_user, pg_ctl, "-D", data, "-l", f"{directory}/server.log", "-w", "start", "-o",
         f"-p {port} -k {directory} -c listen_addresses=127.0.0.1"],
        check=True, stdout=subprocess.DEVNULL,
    )  # fmt: skip
    try:
        yield {"WAREHOUSE_HOST": "127.0.0.1", "WAREHOUSE_PORT": str(port),
               "WAREHOUSE_USER": "postgres", "WAREHOUSE_PASSWORD": ""}  # fmt: skip
    finally:
        subprocess.run(
            [*as_user, pg_ctl, "-D", data, "-m", "immediate", "stop"],
            check=False, stdout=subprocess.DEVNULL,
        )  # fmt: skip
        shutil.rmtree(directory, ignore_errors=True)


def _admin(env: dict[str, str], statement: str) -> None:
    with psycopg.connect(
        host=env["WAREHOUSE_HOST"], port=env["WAREHOUSE_PORT"], user=env["WAREHOUSE_USER"],
        password=env["WAREHOUSE_PASSWORD"] or None, dbname="postgres", autocommit=True,
    ) as conn:  # fmt: skip
        conn.execute(statement)


@pytest.fixture(scope="session")
def warehouse_env(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """A fresh database: on the server named by WAREHOUSE_HOST, else on a temporary one."""
    if os.environ.get("WAREHOUSE_HOST"):
        server = iter([{key: os.environ.get(key, default) for key, default in (
            ("WAREHOUSE_HOST", "localhost"), ("WAREHOUSE_PORT", "5432"),
            ("WAREHOUSE_USER", "postgres"), ("WAREHOUSE_PASSWORD", ""))}])  # fmt: skip
    else:
        server = _start_server()
    env = next(server)
    name = f"credit_test_{uuid.uuid4().hex[:8]}"
    _admin(env, f"CREATE DATABASE {name} ENCODING 'UTF8' TEMPLATE template0")
    with pytest.MonkeyPatch.context() as patch:
        for key, value in (env | {"WAREHOUSE_DB": name}).items():
            patch.setenv(key, value)
        # Keep dbt artifacts of the test run out of the project directory.
        patch.setenv("DBT_TARGET_PATH", str(tmp_path_factory.mktemp("dbt-target")))
        patch.setenv("DBT_LOG_PATH", str(tmp_path_factory.mktemp("dbt-logs")))
        try:
            yield
        finally:
            _admin(env, f"DROP DATABASE {name} WITH (FORCE)")
            next(server, None)


@pytest.fixture(scope="session")
def config() -> GeneratorConfig:
    return CONFIG


@pytest.fixture(scope="session")
def landing(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("landing")
    generate(CONFIG, out, workers=2)
    return out


@pytest.fixture(scope="session")
def warehouse(warehouse_env: None, landing: Path) -> Path:
    """Both landing batches loaded and `dbt build` (models, snapshot, all dbt tests) passed."""
    from data_platform.ingestion.load import load
    from data_platform.ingestion.metrics import run_dbt_tool

    load(str(landing), "main")
    load(str(landing / "late"), "late")
    run_dbt_tool("dbt", "build")
    return landing
