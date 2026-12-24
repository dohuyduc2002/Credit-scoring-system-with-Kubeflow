"""Warehouse connection settings, read from the WAREHOUSE_* environment variables."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).parent / "ingestion" / "sql"


def connect(autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        port=int(os.environ.get("WAREHOUSE_PORT", "5432")),
        user=os.environ.get("WAREHOUSE_USER", "postgres"),
        password=os.environ.get("WAREHOUSE_PASSWORD") or None,
        dbname=os.environ.get("WAREHOUSE_DB", "credit"),
        client_encoding="utf8",
        autocommit=autocommit,
    )


def apply_ddl(conn: psycopg.Connection) -> None:
    """Create schemas and tables; safe to run repeatedly and concurrently."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('credit-ddl'))")
        for path in sorted(SQL_DIR.glob("*.sql")):
            conn.execute(path.read_text())
