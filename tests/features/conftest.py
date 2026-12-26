"""Gold rows in ClickHouse, the applied repository, materialised Redis and both feature servers."""

from __future__ import annotations

import os
import random
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import clickhouse_connect
import httpx
import psycopg
import pytest

from ai_platform.features import online
from ai_platform.ml.contract import load_contract
from tests.features import servers

ROOT = Path(__file__).resolve().parents[2]
CLICKHOUSE_TYPES = {
    "bigint": "Int64",
    "timestamptz": "DateTime64(6, 'UTC')",
    "integer": "Int32",
    "double precision": "Float64",
    "text": "String",
}
APPLIED_AT = datetime(2025, 3, 1, 12, 0, 0, 123456, tzinfo=UTC)
os.environ["FEAST_USAGE"] = "False"


def gold_rows(applicants: int = 40) -> list[dict]:
    """Contract-shaped rows: applicant 1 is complete, applicant 2 has every nullable column null
    but the requested amount (Feast does not store a pushed row without any value)."""
    contract = load_contract()
    rng = random.Random(7)
    rows = []
    for applicant in range(1, applicants + 1):
        row = {}
        for column in contract.columns:
            if column.role == "key":
                value = applicant
            elif column.name == "event_timestamp":
                value = APPLIED_AT + timedelta(days=applicant, microseconds=applicant)
            elif column.name == "created_at":
                value = datetime(2026, 1, 1, tzinfo=UTC)
            elif column.nullable and (
                (applicant == 2 and column.name != "amt_credit")
                or (applicant > 2 and rng.random() < 0.3)
            ):
                value = None
            elif column.type == "text":
                value = rng.choice(["M", "Cash loans", "", "Ünïcode, 'quoted'"])
            elif column.type == "integer":
                value = rng.randint(0, 1)
            else:
                value = rng.choice([0.0, -1.5, 1 / 3, 1e12 + 0.25, rng.uniform(-1e6, 1e6)])
            row[column.name] = value
        rows.append(row)
    return rows


@dataclass
class Stack:
    rows: dict[int, dict]
    clickhouse: object
    read_url: str
    push_url: str

    def replace_gold(self, rows: list[dict]) -> None:
        """Rebuild the table as a dbt run does."""
        contract = load_contract()
        columns = [column.name for column in contract.columns]
        self.clickhouse.command(f"TRUNCATE TABLE {contract.table}")
        self.clickhouse.insert(
            contract.table, [[row[name] for name in columns] for row in rows], column_names=columns
        )

    def _answer(self, applicant: int) -> dict:
        response = httpx.post(
            f"{self.read_url}/get-online-features",
            json=online.request_body(applicant),
            trust_env=False,
            timeout=20,
        )
        response.raise_for_status()
        return response.json()

    def columns(self, applicant: int) -> dict[str, dict]:
        """The feature server's answer by column, named view__feature."""
        body = self._answer(applicant)
        return dict(zip(body["metadata"]["feature_names"], body["results"], strict=True))

    def online(self, applicant: int) -> online.OnlineFeatures | None:
        """The model input, assembled as the KServe transformer and the agents' tool do."""
        contract = load_contract()
        zero = {c.name for c in contract.columns if c.name in contract.features and not c.nullable}
        return online.assemble(self._answer(applicant), contract.numeric, zero)

    def push(self, source: str, rows: list[dict]) -> None:
        """Rows of equal keys as the feature writer sends them."""
        columns = {name: [row[name] for row in rows] for name in rows[0]}
        columns["event_timestamp"] = [at.isoformat() for at in columns["event_timestamp"]]
        response = httpx.post(
            f"{self.push_url}/push",
            json={"push_source_name": source, "to": "online", "df": columns},
            trust_env=False,
            timeout=20,
        )
        assert response.status_code == 200, response.text


def _serve(role: str, processes: list) -> str:
    port = servers.free_port()
    process = subprocess.Popen(
        [sys.executable, "-m", "ai_platform.features", "serve", "--role", role]
        + ["--host", "127.0.0.1", "--port", str(port)],
        cwd=ROOT,
    )
    processes.append(process)
    url = f"http://127.0.0.1:{port}"
    servers.wait_until(
        lambda: httpx.get(f"{url}/health", trust_env=False).status_code == 200,
        process,
        f"{role} feature server",
    )
    return url


@pytest.fixture(scope="session")
def stack():
    before = dict(os.environ)
    contract = load_contract()
    with (
        servers.clickhouse() as ch,
        servers.redis_server() as redis_env,
        servers.postgres() as pg,
    ):
        os.environ.update(**ch, **redis_env, **pg)
        with psycopg.connect(
            host=pg["APP_DB_HOST"],
            port=pg["APP_DB_PORT"],
            user=pg["APP_DB_USER"],
            autocommit=True,
        ) as connection:
            for path in sorted((ROOT / "data_platform/ingestion/sql/app_db").glob("*.sql")):
                connection.execute(path.read_text())
            connection.execute("CREATE SCHEMA IF NOT EXISTS feast")
        client = clickhouse_connect.get_client(
            host=ch["CLICKHOUSE_HOST"], port=int(ch["CLICKHOUSE_PORT"])
        )
        client.command("CREATE DATABASE gold")
        columns = ", ".join(
            f"{c.name} Nullable({CLICKHOUSE_TYPES[c.type]})"
            if c.nullable
            else f"{c.name} {CLICKHOUSE_TYPES[c.type]}"
            for c in contract.columns
        )
        client.command(
            f"CREATE TABLE {contract.table} ({columns}) ENGINE = MergeTree ORDER BY sk_id_curr"
        )
        from ai_platform.features import __main__ as cli

        rows = gold_rows()
        state = Stack({r["sk_id_curr"]: r for r in rows}, client, "", "")
        state.replace_gold(rows)
        processes: list[subprocess.Popen] = []
        try:
            for command in ("apply", "apply", "materialize"):
                cli.main([command])
            state.read_url = _serve("read", processes)
            state.push_url = _serve("push", processes)
            yield state
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                process.wait(timeout=30)
            os.environ.clear()
            os.environ.update(before)
