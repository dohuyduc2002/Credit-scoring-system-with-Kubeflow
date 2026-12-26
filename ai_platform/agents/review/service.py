"""One review: evidence by code, narrative by the agent, verdict by comparing the two."""

import logging
import time

from prometheus_client import Counter, Histogram
from pydantic import ValidationError

from ai_platform.agents.review.a2a import A2AClient, AgentUnavailable
from ai_platform.agents.review.evidence import EvidenceSource, ToolsUnavailable
from ai_platform.agents.review.report import Report, violations
from ai_platform.agents.review.store import ReviewStore, review_id

log = logging.getLogger("credit_reviews")

REVIEWS = Counter("credit_reviews_total", "Finished credit reviews", ["source", "status"])
SECONDS = Histogram(
    "credit_review_duration_seconds",
    "Time to finish a credit review",
    ["source"],
    buckets=(1, 2.5, 5, 10, 30, 60, 120, 300, 600),
)


STALE = "stale evidence: the online store did not yet show the change behind the alert"


class IdempotencyConflict(Exception):
    pass


def _open(row: dict) -> bool:
    """Whether another attempt may run: it never finished, or an analyst retries an incomplete one."""
    unfinished = row["status"] == "pending" or (row["status"] == "incomplete" and row["source"] == "api")
    return unfinished and row["final_decision"] is None


class ReviewService:
    def __init__(
        self,
        store: ReviewStore,
        evidence: EvidenceSource,
        agent: A2AClient,
        prompt_revision: str,
        model_revision: str,
    ) -> None:
        self.store = store
        self.evidence = evidence
        self.agent = agent
        self.prompt_revision = prompt_revision
        self.model_revision = model_revision

    def review(
        self,
        source: str,
        idempotency_key: str,
        sk_id_curr: int,
        question: str,
        requested_by: str,
        alert: dict | None = None,
    ) -> tuple[dict, bool]:
        """Return the stored review and whether this call produced it.

        Raises ApplicantNotFound or ToolsUnavailable when there is no evidence to store.
        """
        start = time.perf_counter()
        existing = self.store.get(review_id(source, idempotency_key))
        if existing:
            if existing["sk_id_curr"] != sk_id_curr:
                raise IdempotencyConflict("this request id already belongs to another applicant")
            if not _open(existing):
                return existing, False
        evidence = self.evidence.collect(sk_id_curr, alert["rule"] if alert else None)
        row, claimed = self.store.claim(
            evidence,
            source=source,
            idempotency_key=idempotency_key,
            sk_id_curr=sk_id_curr,
            question=question,
            requested_by=requested_by,
            alert=alert,
            prompt_revision=self.prompt_revision,
            model_revision=self.model_revision,
        )
        if not claimed:
            return row, False
        id_ = row["review_id"]
        status, reasons, report, task_id = self._ask(f"{id_}-{row['attempts']}", question, evidence)
        if evidence["stale"]:
            # The score was computed without the values that raised the alert, so it is not current.
            status, reasons = "incomplete", [STALE, *reasons]
        finished = self.store.finish(id_, status, reasons, evidence, report, task_id)
        REVIEWS.labels(source, status).inc()
        SECONDS.labels(source).observe(time.perf_counter() - start)
        log.info("review %s finished as %s", id_, status)
        return finished, True

    def _ask(
        self, message_id: str, question: str, evidence: dict
    ) -> tuple[str, list[str], dict | None, str | None]:
        try:
            reply = self.agent.ask(message_id, question)
        except AgentUnavailable as error:
            return "incomplete", [f"agent unavailable: {error}"], None, None
        try:
            report = Report.model_validate(reply.data)
        except ValidationError:
            return "rejected", ["agent output is not a valid report"], {"text": reply.text}, reply.task_id
        passages = {p["chunk_id"]: p for p in evidence["passages"]}
        try:
            cited = self.evidence.passages(sorted({c.chunk_id for c in report.citations} - passages.keys()))
        except ToolsUnavailable as error:
            return "incomplete", [f"citations not verified: {error}"], reply.data, reply.task_id
        passages |= cited
        # Keep the full text of everything the report relies on, not only what the service searched for.
        evidence["passages"] += list(cited.values())
        found = violations(report, evidence, passages)
        if found:
            return "rejected", found, reply.data, reply.task_id
        if report.status != "answered":
            return "incomplete", [f"agent status: {report.status}"], reply.data, reply.task_id
        return "complete", [], reply.data, reply.task_id
