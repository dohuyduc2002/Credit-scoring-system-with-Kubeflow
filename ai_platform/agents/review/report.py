"""The agent's report, checked in code against evidence the service read itself."""

import math
import re
from typing import Literal

from pydantic import BaseModel, ConfigDict


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Score(Strict):
    sk_id_curr: int
    probability_default: float
    decision: Literal["approve", "decline"]
    model_name: str
    model_version: str
    request_id: str


class Citation(Strict):
    chunk_id: str
    title: str


class Report(Strict):
    """Mirrors prompts/decision-report.schema.json."""

    status: Literal["answered", "insufficient_evidence", "refused"]
    summary: str
    score: Score | None
    reasons: list[str]
    citations: list[Citation]
    data_gaps: list[str]


PROTECTED_TERMS = re.compile(
    r"\b(code_gender|name_family_status|gender|male|female|marital|married|widow(ed)?|family status|"
    r"ethnicity|religion|disabilit\w*|sexual orientation|political)\b",
    re.IGNORECASE,
)


def violations(report: Report, evidence: dict, passages: dict[str, dict]) -> list[str]:
    """Every way the report contradicts the evidence. `passages` maps each real chunk id to its chunk.

    Only the structured fields can be checked; the narrative is the model's own text and is not verified,
    apart from the screen for protected attributes.
    """
    found = []
    expected = evidence["score"]
    score = report.score
    if score is None:
        if report.status == "answered":
            found.append("answered without a model score")
    else:
        for field in ("sk_id_curr", "decision", "model_name", "model_version"):
            if getattr(score, field) != expected[field]:
                found.append(f"score.{field} differs from the credit_scoring result")
        if not math.isclose(
            score.probability_default, expected["probability_default"], rel_tol=0, abs_tol=1e-12
        ):
            found.append("score.probability_default differs from the credit_scoring result")
    for citation in report.citations:
        passage = passages.get(citation.chunk_id)
        if passage is None:
            found.append(f"cited chunk {citation.chunk_id!r} does not exist")
        elif citation.title != passage["title"]:
            found.append(f"citation title of {citation.chunk_id!r} differs from the policy corpus")
    if PROTECTED_TERMS.search(" ".join([report.summary, *report.reasons])):
        found.append("narrative mentions a protected attribute")
    return found
