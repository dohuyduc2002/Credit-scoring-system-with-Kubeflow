"""Connections: ClickHouse (CLICKHOUSE_*) is the warehouse, PostgreSQL (APP_DB_*) app state."""

from __future__ import annotations

import os
from pathlib import Path

import clickhouse_connect
import psycopg
from clickhouse_connect.driver.client import Client

SQL_DIR = Path(__file__).parent / "ingestion" / "sql"

# join_use_nulls: an unmatched join must give NULL, never 0 or ''.
CLICKHOUSE_SETTINGS = {
    "join_use_nulls": 1,
    "session_timezone": "UTC",
    "enable_extended_results_for_datetime_functions": 1,
}


def clickhouse() -> Client:
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
        settings=CLICKHOUSE_SETTINGS,
        # No implicit session: a client can then be shared and retried freely.
        autogenerate_session_id=False,
    )


def app_connect(autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("APP_DB_HOST", "localhost"),
        port=int(os.environ.get("APP_DB_PORT", "5432")),
        user=os.environ.get("APP_DB_USER", "postgres"),
        password=os.environ.get("APP_DB_PASSWORD") or None,
        dbname=os.environ.get("APP_DB_NAME", "credit"),
        client_encoding="utf8",
        autocommit=autocommit,
    )


def apply_app_ddl(conn: psycopg.Connection) -> None:
    """Create the ops and serving objects; safe to run repeatedly and concurrently."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('credit-ddl'))")
        for path in sorted((SQL_DIR / "app_db").glob("*.sql")):
            conn.execute(path.read_text())


def apply_clickhouse_ddl(client: Client) -> None:
    """Create the warehouse databases, bronze tables and gold.metric_daily (idempotent)."""
    for path in sorted((SQL_DIR / "clickhouse").glob("*.sql")):
        for statement in path.read_text().split(";\n"):
            code = [line for line in statement.splitlines() if not line.startswith("--")]
            if "".join(code).strip():
                client.command("\n".join(code))
