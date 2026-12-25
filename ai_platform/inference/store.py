"""Prediction log in the application database."""

from __future__ import annotations

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool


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
        async with self.pool.connection() as connection, connection.cursor() as cursor:
            await cursor.executemany(
                "INSERT INTO ops.prediction_log (request_id, sk_id_curr, model_name, "
                "model_version, probability, decision, features) VALUES (%(request_id)s, "
                "%(sk_id_curr)s, %(model_name)s, %(model_version)s, %(probability_default)s, "
                "%(decision)s, %(features)s)",
                [{**row, "features": Jsonb(row["features"])} for row in rows],
            )
