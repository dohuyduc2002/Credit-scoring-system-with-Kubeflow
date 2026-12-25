"""Pooled read-only access to the application database for the tool servers."""

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from ai_platform.agents.server import ToolFailure, tracer


class Database:
    def __init__(self, conninfo: str) -> None:
        self.pool = ConnectionPool(
            conninfo,
            min_size=0,
            max_size=4,
            timeout=5,
            kwargs={"row_factory": dict_row},
            check=ConnectionPool.check_connection,
            open=True,
        )

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        """A read-only connection; database failures surface as a ToolFailure without details."""
        try:
            with tracer.start_as_current_span("app_db.query"), self.pool.connection() as conn:
                yield conn
        except (psycopg.Error, PoolTimeout) as error:
            raise ToolFailure("database_unavailable", "the database query failed") from error

    def ping(self) -> None:
        with self.connection() as conn:
            conn.execute("select 1")

    def close(self) -> None:
        self.pool.close()
