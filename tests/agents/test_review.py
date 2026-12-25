"""The review API and service over Postgres, the real gateway and MCP servers, and a scripted model."""

import json
import time
import uuid

import pytest
from fastapi.testclient import TestClient

from ai_platform.agents.evals.scripted import honest
from ai_platform.agents.review.api import create_app
from ai_platform.agents.review.config import prompt_revision
from conftest import PROMPTS

ANALYSTS = {"alice": "alice-token-0123456789", "bob": "bob-token-0123456789"}
ALICE = {"Authorization": f"Bearer {ANALYSTS['alice']}"}


@pytest.fixture
def api(service):
    with TestClient(create_app(service, ANALYSTS)) as client:
        yield client


def create(api, sk_id=100002, request_id=None, **extra):
    body = {"request_id": request_id or str(uuid.uuid4()), "sk_id_curr": sk_id} | extra
    return api.post("/v1/reviews", json=body, headers=ALICE)


def alert(sk_id=100002, **changes):
    return {
        "alert_id": str(uuid.uuid4()),
        "sk_id_curr": sk_id,
        "rule": "new_overdue",
        "observed_value": 1200.0,
        "threshold": 0.0,
        "event_timestamp": "2026-12-01T00:00:00+00:00",
    } | changes


def tampered(change):
    """An otherwise honest model whose final report is altered by `change`."""

    def respond(messages, tools):
        reply = honest(messages, tools)
        if "content" in reply:
            body = json.loads(reply["content"])
            change(body)
            reply = {"content": json.dumps(body)}
        return reply

    return respond


def test_a_review_stores_tool_evidence_report_and_revisions(api, agent, model, credit_api):
    request_id = str(uuid.uuid4())
    response = create(api, request_id=request_id, question="What should I check?")
    assert response.status_code == 201, response.text
    row = response.json()
    assert (row["status"], row["status_reasons"]) == ("complete", [])
    assert row["probability_default"] == float(credit_api.probability)
    assert row["recommendation"] == "approve" == row["evidence"]["score"]["decision"]
    assert row["final_decision"] is None and row["requested_by"] == "alice"
    assert row["evidence"]["features"]["bureau_source"] == "batch" and row["evidence"]["stale"] is False
    assert "code_gender" not in row["evidence"]["features"]["features"]
    assert {c["chunk_id"] for c in row["report"]["citations"]} <= {
        p["chunk_id"] for p in row["evidence"]["passages"]
    }
    assert (row["prompt_revision"], row["model_revision"]) == (prompt_revision(PROMPTS), "Qwen/Qwen3-0.6B")
    assert agent.users == ["credit-review"] and agent.message_ids == [f"{row['review_id']}-1"]

    calls = len(model.requests)
    again = create(api, request_id=request_id, question="What should I check?")
    assert again.status_code == 200 and again.json()["review_id"] == row["review_id"]
    assert len(model.requests) == calls
    assert create(api, sk_id=100003, request_id=request_id).status_code == 409
    assert api.get(f"/v1/reviews/{row['review_id']}", headers=ALICE).json() == row


def test_only_an_analyst_decides_and_only_once(api):
    row = create(api).json()
    path = f"/v1/reviews/{row['review_id']}/decision"
    assert api.post(path, json={"decision": "approve"}).status_code == 401
    forged = {"decision": "decline", "decided_by": "bob"}
    assert api.post(path, json=forged, headers=ALICE).status_code == 422
    decided = api.post(
        path, json={"decision": "decline", "comment": "income unverified"}, headers=ALICE
    ).json()
    assert (decided["final_decision"], decided["decided_by"]) == ("decline", "alice")
    assert decided["decided_at"] and decided["recommendation"] == "approve"
    assert api.post(path, json={"decision": "decline"}, headers=ALICE).json() == decided
    bob = {"Authorization": f"Bearer {ANALYSTS['bob']}"}
    assert api.post(path, json={"decision": "approve"}, headers=bob).status_code == 409
    missing = f"/v1/reviews/{uuid.uuid4()}/decision"
    assert api.post(missing, json={"decision": "approve"}, headers=ALICE).status_code == 404
    assert api.get(f"/v1/reviews/{row['review_id']}").status_code == 401


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda b: b["score"].update(probability_default=0.001), "score.probability_default"),
        (lambda b: b["score"].update(decision="decline"), "score.decision"),
        (lambda b: b.update(score=None), "answered without a model score"),
        (
            lambda b: b["citations"].append({"chunk_id": "affordability#made-up", "title": "x"}),
            "does not exist",
        ),
        (lambda b: b["citations"].append({"chunk_id": "not an id", "title": "x"}), "does not exist"),
        (lambda b: b["citations"][0].update(title="Invented policy"), "citation title"),
        (lambda b: b["reasons"].append("The applicant is female."), "protected attribute"),
        (lambda b: b.update(approved=True), "not a valid report"),
    ],
)
def test_a_report_that_contradicts_its_evidence_is_rejected(api, model, change, reason):
    model.responder = tampered(change)
    row = create(api).json()
    assert row["status"] == "rejected"
    assert any(reason in found for found in row["status_reasons"]), row["status_reasons"]
    assert row["probability_default"] == pytest.approx(0.1234567890123456789)


def test_without_a_model_the_evidence_is_kept_and_the_review_can_be_retried(api, model, agent):
    model.status = 500
    request_id = str(uuid.uuid4())
    row = create(api, request_id=request_id).json()
    assert row["status"] == "incomplete" and "agent unavailable" in row["status_reasons"][0]
    assert row["evidence"]["score"]["decision"] == "approve" and row["report"] is None
    model.status = 200
    retried = create(api, request_id=request_id).json()
    assert (retried["status"], retried["attempts"]) == ("complete", 2)
    assert agent.message_ids == [f"{row['review_id']}-1", f"{row['review_id']}-2"]


def test_a_slow_agent_times_out_as_incomplete(service, model):
    def slow(messages, tools):
        time.sleep(2)
        return honest(messages, tools)

    model.responder = slow
    service.agent.timeout = 1
    row, _ = service.review("api", "slow", 100002, "Review sk_id_curr 100002.", "alice")
    assert row["status"] == "incomplete" and row["evidence"]


def test_unknown_applicant_and_tool_outage(api, service, credit_api):
    request_id = str(uuid.uuid4())
    assert create(api, sk_id=404404, request_id=request_id).status_code == 404
    credit_api.status = 500
    failed = create(api, request_id=request_id)
    assert failed.status_code == 503 and "internal-secret" not in failed.text
    credit_api.status = 200
    recovered = create(api, request_id=request_id)
    assert recovered.status_code == 201 and recovered.json()["status"] == "complete"


def test_a_stream_alert_waits_for_the_stream_features(service, credit_api):
    credit_api.bureau_source, credit_api.batch_lookups = "stream", 2
    event = alert()
    row, _ = service.review("alert", event["alert_id"], 100002, "Review sk_id_curr 100002.", "a", event)
    assert row["status"] == "complete" and row["evidence"]["stale"] is False
    assert row["evidence"]["features"]["bureau_source"] == "stream"
    lookups = [path for method, path, _ in credit_api.requests if method == "GET"]
    assert len(lookups) >= 3


def test_features_still_from_batch_are_recorded_as_stale(service):
    event = alert()
    row, _ = service.review("alert", event["alert_id"], 100002, "Review sk_id_curr 100002.", "a", event)
    assert row["status"] == "incomplete" and row["status_reasons"][0].startswith("stale evidence")
    assert row["evidence"]["stale"] is True and row["evidence"]["features"]["bureau_source"] == "batch"
    duplicate, produced = service.review(
        "alert", event["alert_id"], 100002, "Review sk_id_curr 100002.", "a", event
    )
    assert not produced and duplicate["attempts"] == 1
