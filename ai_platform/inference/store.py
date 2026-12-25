"""Warehouse access: online feature lookup and prediction logging."""

from __future__ import annotations

from datetime import datetime

from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from ai_platform.ml.contract import FeatureContract


class Store:
    def __init__(self, dsn: str, timeout: float, contract: FeatureContract) -> None:
        self.pool = AsyncConnectionPool(
            dsn,
            min_size=1,
            max_size=10,
            timeout=timeout,
            check=AsyncConnectionPool.check_connection,
            open=False,
        )
        self.contract = contract
        self._select = sql.SQL("SELECT event_timestamp, {} FROM {} WHERE {} = %s").format(
            sql.SQL(", ").join(map(sql.Identifier, contract.features)),
            sql.Identifier(*contract.table.split(".")),
            sql.Identifier(contract.key),
        )

    async def features(self, sk_id_curr: int) -> tuple[datetime, dict] | None:
        async with self.pool.connection() as connection:
            cursor = await connection.execute(self._select, (sk_id_curr,))
            row = await cursor.fetchone()
        if row is None:
            return None
        values = dict(zip(self.contract.features, row[1:], strict=True))
        return row[0], values

    async def log(self, rows: list[dict]) -> None:
        async with self.pool.connection() as connection, connection.cursor() as cursor:
            await cursor.executemany(
                "INSERT INTO ops.prediction_log (request_id, sk_id_curr, model_name, "
                "model_version, probability, decision, features) VALUES (%(request_id)s, "
                "%(sk_id_curr)s, %(model_name)s, %(model_version)s, %(probability_default)s, "
                "%(decision)s, %(features)s)",
                [{**row, "features": Jsonb(row["features"])} for row in rows],
            )

    async def ping(self) -> None:
        async with self.pool.connection() as connection:
            await connection.execute("SELECT 1")
