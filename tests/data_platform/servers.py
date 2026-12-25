"""Throwaway ClickHouse and PostgreSQL servers for the tests."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest


def _binary(name: str) -> str | None:
    found = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"))
    return shutil.which(name) or (str(found[-1]) if found else None)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_postgres() -> Iterator[dict[str, str]]:
    """A temporary PostgreSQL for the app database (yields APP_DB_* variables)."""
    initdb, pg_ctl = _binary("initdb"), _binary("pg_ctl")
    if not initdb or not pg_ctl:
        pytest.skip("no PostgreSQL server binaries")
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
        yield {"APP_DB_HOST": "127.0.0.1", "APP_DB_PORT": str(port), "APP_DB_USER": "postgres",
               "APP_DB_PASSWORD": "", "APP_DB_NAME": "postgres"}  # fmt: skip
    finally:
        subprocess.run(
            [*as_user, pg_ctl, "-D", data, "-m", "immediate", "stop"],
            check=False, stdout=subprocess.DEVNULL,
        )  # fmt: skip
        shutil.rmtree(directory, ignore_errors=True)


def start_clickhouse() -> Iterator[dict[str, str]]:
    """A temporary ClickHouse server (yields CLICKHOUSE_* variables).

    Needs the binary (CLICKHOUSE_BINARY or `clickhouse` on PATH): the warehouse databases have
    fixed names, so the tests never run against a server somebody else is using.
    """
    binary = os.environ.get("CLICKHOUSE_BINARY") or shutil.which("clickhouse")
    if not binary:
        pytest.skip("no ClickHouse server binary (set CLICKHOUSE_BINARY)")
    with tempfile.TemporaryDirectory(prefix="ch-test-") as directory:
        http, tcp, interserver = _free_port(), _free_port(), _free_port()
        (Path(directory) / "store").mkdir()
        log = (Path(directory) / "server.log").open("w")
        server = subprocess.Popen(
            [binary, "server", "--", f"--path={directory}/store/", f"--http_port={http}",
             f"--tcp_port={tcp}", f"--interserver_http_port={interserver}", "--mysql_port=0",
             "--postgresql_port=0", "--listen_host=127.0.0.1", "--logger.level=warning",
             "--logger.console=1"],
            cwd=directory, stdout=log, stderr=subprocess.STDOUT,
        )  # fmt: skip
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            deadline = time.monotonic() + 60
            while True:
                try:
                    opener.open(f"http://127.0.0.1:{http}/ping", timeout=1)
                    break
                except OSError:
                    if server.poll() is not None or time.monotonic() > deadline:
                        pytest.fail(
                            (Path(directory) / "server.log").read_text()[-3000:]
                        )
                    time.sleep(0.2)
            yield {"CLICKHOUSE_HOST": "127.0.0.1", "CLICKHOUSE_PORT": str(http),
                   "CLICKHOUSE_USER": "default", "CLICKHOUSE_PASSWORD": ""}  # fmt: skip
        finally:
            server.terminate()
            server.wait(timeout=60)
            log.close()


def servers(artifacts: Path) -> Iterator[None]:
    """Point the environment at two fresh servers; dbt artifacts go to `artifacts`."""
    clickhouse, postgres = start_clickhouse(), start_postgres()
    env = next(clickhouse) | next(postgres)
    try:
        with pytest.MonkeyPatch.context() as patch:
            for key, value in env.items():
                patch.setenv(key, value)
            patch.setenv("DBT_TARGET_PATH", str(artifacts / "target"))
            patch.setenv("DBT_LOG_PATH", str(artifacts / "logs"))
            patch.setenv("no_proxy", "127.0.0.1,localhost")
            yield
    finally:
        next(clickhouse, None)
        next(postgres, None)
