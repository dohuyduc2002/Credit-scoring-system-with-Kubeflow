"""ops.credit_reviews: idempotent claims, one outcome per attempt, one human decision."""

import uuid

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "credit-reviews")

# The row is created with its evidence, so none is ever without it. A crashed attempt stays 'pending'
# and is taken over; an analyst may also retry an incomplete review.
CLAIM = """
insert into ops.credit_reviews as r
    (review_id, source, idempotency_key, sk_id_curr, question, requested_by, alert,
     prompt_revision, model_revision, evidence, probability_default, recommendation)
values (%(review_id)s, %(source)s, %(idempotency_key)s, %(sk_id_curr)s, %(question)s, %(requested_by)s,
        %(alert)s, %(prompt_revision)s, %(model_revision)s, %(evidence)s, %(probability_default)s,
        %(recommendation)s)
on conflict (source, idempotency_key) do update
set attempts = r.attempts + 1, status = 'pending', updated_at = now(),
    prompt_revision = excluded.prompt_revision, model_revision = excluded.model_revision,
    evidence = excluded.evidence, probability_default = excluded.probability_default,
    recommendation = excluded.recommendation
where r.final_decision is null and r.sk_id_curr = excluded.sk_id_curr
    and (r.status = 'pending' or (r.status = 'incomplete' and r.source = 'api'))
returning *
"""


def review_id(source: str, idempotency_key: str) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, f"{source}:{idempotency_key}")


class ReviewStore:
    def __init__(self, conninfo: str) -> None:
        self.pool = ConnectionPool(
            conninfo, min_size=1, max_size=8, timeout=5, kwargs={"row_factory": dict_row, "autocommit": True}
        )

    def _one(self, query: str, params: dict) -> dict | None:
        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchone()

    def get(self, id_: uuid.UUID) -> dict | None:
        return self._one("select * from ops.credit_reviews where review_id = %(id)s", {"id": id_})

    def claim(self, evidence: dict, **row) -> tuple[dict, bool]:
        """Store the evidence under a claim. False when another outcome already stands."""
        row["review_id"] = review_id(row["source"], row["idempotency_key"])
        row["alert"] = Jsonb(row["alert"]) if row["alert"] else None
        row["evidence"] = Jsonb(evidence)
        row["probability_default"] = evidence["score"]["probability_default"]
        row["recommendation"] = evidence["score"]["decision"]
        claimed = self._one(CLAIM, row)
        return (claimed, True) if claimed else (self.get(row["review_id"]), False)

    def finish(
        self,
        id_: uuid.UUID,
        status: str,
        reasons: list[str],
        evidence: dict,
        report: dict | None,
        task_id: str | None,
    ) -> dict:
        """Record the outcome. The first terminal outcome wins over a concurrent attempt."""
        finished = self._one(
            "update ops.credit_reviews set status = %(status)s, status_reasons = %(reasons)s, "
            "evidence = %(evidence)s, report = %(report)s, agent_task_id = %(task_id)s, updated_at = now() "
            "where review_id = %(id)s and status = 'pending' returning *",
            {
                "id": id_,
                "status": status,
                "reasons": Jsonb(reasons),
                "evidence": Jsonb(evidence),
                "report": Jsonb(report) if report is not None else None,
                "task_id": task_id,
            },
        )
        return finished or self.get(id_)

    def decide(self, id_: uuid.UUID, decision: str, analyst: str, comment: str | None) -> dict | None:
        """Store a person's decision once. None when the review is pending, unknown or already decided."""
        return self._one(
            "update ops.credit_reviews set final_decision = %(decision)s, decided_by = %(analyst)s, "
            "decided_at = now(), decision_comment = %(comment)s, updated_at = now() "
            "where review_id = %(id)s and final_decision is null and status <> 'pending' returning *",
            {"id": id_, "decision": decision, "analyst": analyst, "comment": comment},
        )
