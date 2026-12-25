"""Private ClickHouse, Redis and PostgreSQL servers for one test session.

Always started here on free ports: the tests create and drop tables, so they must never
reach a server that somebody else owns. Binaries come from PATH, or ``CLICKHOUSE_BINARY``.
"""

from __future__ import annotations

import contextlib
import getpass
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import clickhouse_connect
import httpx
import psycopg
import redis
from clickhouse_connect.driver.exceptions import Error as ClickHouseError

# What a server raises while it is not accepting connections yet.
NOT_UP = (ClickHouseError, redis.ConnectionError, httpx.TransportError)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(ready, process: subprocess.Popen, what: str, seconds: float = 60) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{what} exited with {process.returncode} during start-up")
        with contextlib.suppress(*NOT_UP):
            if ready():
                return
        time.sleep(0.25)
    raise RuntimeError(f"{what} did not become ready")


@contextmanager
def running(command: list[str], cwd: Path, **kwargs) -> Iterator[subprocess.Popen]:
    with (cwd / "log").open("ab") as log:
        process = subprocess.Popen(command, cwd=cwd, stdout=log, stderr=log, **kwargs)
        try:
            yield process
        finally:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=30)


@contextmanager
def clickhouse() -> Iterator[dict[str, str]]:
    binary = os.getenv("CLICKHOUSE_BINARY") or shutil.which("clickhouse")
    assert binary, "install ClickHouse or set CLICKHOUSE_BINARY"
    with tempfile.TemporaryDirectory(prefix="credit-ch-") as directory:
        base = Path(directory)
        (base / "data").mkdir()
        http, native, interserver = free_port(), free_port(), free_port()
        command = [
            binary,
            "server",
            "--",
            "--listen_host=127.0.0.1",
            f"--path={base / 'data'}/",
            f"--http_port={http}",
            f"--tcp_port={native}",
            f"--interserver_http_port={interserver}",
            "--mysql_port=0",
            "--postgresql_port=0",
        ]
        env = {
            "CLICKHOUSE_HOST": "127.0.0.1",
            "CLICKHOUSE_PORT": str(http),
            "CLICKHOUSE_USER": "default",
            "CLICKHOUSE_PASSWORD": "",
        }
        with running(command, base) as process:
            wait_until(
                lambda: clickhouse_connect.get_client(host="127.0.0.1", port=http).ping(),
                process,
                "clickhouse",
            )
            yield env


@contextmanager
def redis_server() -> Iterator[dict[str, str]]:
    binary = shutil.which("redis-server")
    assert binary, "install redis-server"
    with tempfile.TemporaryDirectory(prefix="credit-redis-") as directory:
        port, password = free_port(), secrets.token_hex(16)
        config = Path(directory) / "redis.conf"
        config.write_text(
            f"port {port}\nbind 127.0.0.1\nrequirepass {password}\nsave ''\nappendonly no\n"
        )
        client = redis.Redis(port=port, password=password)
        with running([binary, str(config)], Path(directory)) as process:
            wait_until(client.ping, process, "redis")
            yield {"FEAST_REDIS_URL": f"redis://:{password}@127.0.0.1:{port}/0"}


@contextmanager
def postgres() -> Iterator[dict[str, str]]:
    bindirs = sorted(Path("/usr/lib/postgresql").glob("*/bin"))
    pg_ctl = shutil.which("pg_ctl") or (str(bindirs[-1] / "pg_ctl") if bindirs else None)
    assert pg_ctl, "install PostgreSQL"
    base = Path(tempfile.mkdtemp(prefix="credit-pg-"))
    run_as = []
    if getpass.getuser() == "root":
        shutil.chown(base, "postgres")
        run_as = ["runuser", "-u", "postgres", "--"]
    port, data = free_port(), base / "data"
    initdb = [str(Path(pg_ctl).parent / "initdb"), "-U", "postgres", "-A", "trust"]
    subprocess.run([*run_as, *initdb, "-D", str(data)], check=True, capture_output=True)
    control = [*run_as, pg_ctl, "-D", str(data), "-w"]
    options = f"-p {port} -k {base} -c listen_addresses=127.0.0.1 -c fsync=off"
    subprocess.run(
        [*control, "-l", str(base / "log"), "-o", options, "start"],
        check=True,
        capture_output=True,
    )
    env = {
        "APP_DB_HOST": "127.0.0.1",
        "APP_DB_PORT": str(port),
        "APP_DB_USER": "postgres",
        "APP_DB_PASSWORD": "",
        "APP_DB_NAME": "postgres",
    }
    try:
        with psycopg.connect(host="127.0.0.1", port=port, user="postgres") as connection:
            found = connection.execute("SHOW data_directory").fetchone()[0]
        assert Path(found) == data, "another PostgreSQL answered on our port"
        yield env
    finally:
        subprocess.run([*control, "-m", "immediate", "stop"], check=False, capture_output=True)
        shutil.rmtree(base, ignore_errors=True)
