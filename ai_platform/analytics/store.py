"""ops.analyses is the index of runs, ops.analysis_decisions the record of who decided what."""

import uuid
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "credit-analyses")
JSON_COLUMNS = {"gate", "view", "pending_decision"}


class NotFound(LookupError):
    pass


class Conflict(RuntimeError):
    pass


class Store:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=8,
            timeout=5,
            open=True,
            kwargs={"row_factory": dict_row, "autocommit": True},
        )

    def close(self) -> None:
        self.pool.close()

    def ping(self) -> None:
        with self.pool.connection() as conn:
            conn.execute("select 1 from ops.analyses limit 1")

    def get(self, id_: str) -> dict:
        with self.pool.connection() as conn:
            row = conn.execute("select * from ops.analyses where analysis_id = %s", (id_,)).fetchone()
        if row is None:
            raise NotFound("no such analysis")
        return row

    def create(self, request_id: str, question: str, analyst: str) -> dict:
        """The row of this request_id, new or existing. Conflict when it carried another question."""
        id_ = uuid.uuid5(NAMESPACE, request_id)
        with self.pool.connection() as conn:
            conn.execute(
                "insert into ops.analyses (analysis_id, request_id, question, requested_by) "
                "values (%s, %s, %s, %s) on conflict (request_id) do nothing",
                (id_, request_id, question, analyst),
            )
        row = self.get(str(id_))
        if row["question"] != question:
            raise Conflict("this request_id was used with another question")
        return row

    def update(self, id_: str, **fields) -> None:
        values = [Jsonb(v) if k in JSON_COLUMNS and v is not None else v for k, v in fields.items()]
        assignments = ", ".join(f"{name} = %s" for name in fields)
        with self.pool.connection() as conn:
            conn.execute(
                f"update ops.analyses set {assignments}, updated_at = now() where analysis_id = %s",
                [*values, id_],
            )

    def decide(
        self, id_: str, gate: str, decision: str, ref: str, comment: str | None, analyst: str
    ) -> tuple[dict, bool]:
        """Record a decision on what is shown now and queue the run. False for a replayed decision."""
        with self.pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "select * from ops.analyses where analysis_id = %s for update", (id_,)
            ).fetchone()
            if row is None:
                raise NotFound("no such analysis")
            shown = row["gate"]
            if row["status"] != "waiting" or not shown or (shown["gate"], shown["ref"]) != (gate, ref):
                last = conn.execute(
                    "select gate, decision, ref, decided_by from ops.analysis_decisions "
                    "where analysis_id = %s order by decision_id desc limit 1",
                    (id_,),
                ).fetchone()
                replay = {"gate": gate, "decision": decision, "ref": ref, "decided_by": analyst}
                if last == replay:
                    return row, False
                raise Conflict("the run is not waiting at that gate, or what it shows has changed")
            at = conn.execute(
                "insert into ops.analysis_decisions (analysis_id, gate, decision, ref, comment, decided_by) "
                "values (%s, %s, %s, %s, %s, %s) returning decided_at",
                (id_, gate, decision, ref, comment, analyst),
            ).fetchone()["decided_at"]
            resume = {
                "decision": decision,
                "comment": comment,
                "by": analyst,
                "at": at.isoformat(),
                "ref": ref,
            }
            row = conn.execute(
                "update ops.analyses set status = 'running', gate = null, pending_decision = %s, "
                "updated_at = now() where analysis_id = %s returning *",
                (Jsonb(resume), id_),
            ).fetchone()
        return row, True

    def running(self, retry_seconds: float) -> list[str]:
        """Runs waiting for a worker; a failed one only after a pause that grows with each failure."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                "select analysis_id from ops.analyses where status = 'running' "
                "and updated_at <= now() - make_interval(secs => failures * %s) order by updated_at",
                (retry_seconds,),
            ).fetchall()
        return [str(row["analysis_id"]) for row in rows]

    @contextmanager
    def lease(self, id_: str) -> Iterator[bool]:
        """A session advisory lock on its own connection: it is released even if the process dies."""
        with psycopg.connect(self.conninfo, autocommit=True) as conn:
            query = "select pg_try_advisory_lock(hashtextextended(%s, 0))"
            yield conn.execute(query, (id_,)).fetchone()[0]
