"""Copy gold.metric_daily from ClickHouse into serving.metric_daily in Postgres.

The table is replaced inside one transaction with DELETE + COPY: under MVCC readers keep
seeing the previous rows until the commit (TRUNCATE would let them see an empty table), and
the table itself, with its grants, stays. Features are not published here: Feast loads them
from ClickHouse into Redis.
"""

from __future__ import annotations

from psycopg import sql

from data_platform import db
from data_platform.contracts import CONTRACT_DIR, load_contract


class PublishError(RuntimeError):
    pass


def publish_serving() -> dict[str, int]:
    columns = [c["name"] for c in load_contract(CONTRACT_DIR / "gold_metric_daily.yml")["columns"]]
    client = db.clickhouse()
    data = client.query_arrow(f"SELECT {', '.join(columns)} FROM gold.metric_daily")
    if not data.num_rows:
        raise PublishError("gold.metric_daily is empty; serving.metric_daily was left unchanged")
    target = sql.Identifier("serving", "metric_daily")
    column_list = sql.SQL(", ").join(map(sql.Identifier, columns))
    with db.app_connect(autocommit=True) as conn:
        db.apply_app_ddl(conn)
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtext('publish-serving'))")
            conn.execute(sql.SQL("DELETE FROM {}").format(target))
            statement = sql.SQL("COPY {} ({}) FROM STDIN").format(target, column_list)
            with conn.cursor() as cursor, cursor.copy(statement) as copy:
                for batch in data.to_batches(max_chunksize=10_000):
                    for row in zip(*(c.to_pylist() for c in batch.columns), strict=True):
                        copy.write_row(row)  # None becomes NULL
            written = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(target)).fetchone()[0]
            if written != data.num_rows:
                # Raising rolls the replacement back.
                raise PublishError(f"{written} rows written, gold.metric_daily had {data.num_rows}")
    return {"metric_daily": written}
