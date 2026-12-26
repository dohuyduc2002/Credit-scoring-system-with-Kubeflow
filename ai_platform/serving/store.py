"""Prediction log in the application database (ops.prediction_log), read by drift monitoring."""

from __future__ import annotations

import os

from psycopg.conninfo import make_conninfo
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool


def app_db_dsn() -> str:
    return make_conninfo(
        host=os.getenv("APP_DB_HOST", "localhost"),
        port=os.getenv("APP_DB_PORT", "5432"),
        user=os.getenv("APP_DB_USER", "credit"),
        password=os.getenv("APP_DB_PASSWORD", ""),
        dbname=os.getenv("APP_DB_NAME", "credit"),
        connect_timeout="3",
        # A SQL_ASCII database would otherwise hand text columns back as bytes.
        client_encoding="utf8",
    )


class PredictionLog:
    def __init__(self, dsn: str, timeout: float) -> None:
        self.pool = AsyncConnectionPool(
            dsn,
            min_size=1,
            max_size=10,
            timeout=timeout,
            check=AsyncConnectionPool.check_connection,
            open=False,
        )

    async def write(self, rows: list[dict]) -> None:
        # The first write opens the pool: it needs a running event loop, and the database being
        # down must not stop the transformer from starting.
        await self.pool.open()
        async with self.pool.connection() as connection, connection.cursor() as cursor:
            await cursor.executemany(
                "INSERT INTO ops.prediction_log (request_id, sk_id_curr, model_name, "
                "model_version, probability, decision, features) VALUES (%(request_id)s, "
                "%(sk_id_curr)s, %(model_name)s, %(model_version)s, %(probability_default)s, "
                "%(decision)s, %(features)s)",
                [{**row, "features": Jsonb(row["features"])} for row in rows],
            )
