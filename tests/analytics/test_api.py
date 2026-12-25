"""analytics-api over real PostgreSQL: gates, idempotency, restarts and replicas."""

import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from ai_platform.analytics.api import create_app
from ai_platform.analytics.evals.scripted import ScriptedModel, planner
from ai_platform.analytics.graph import build
from ai_platform.analytics.service import Service, checkpointer
from ai_platform.analytics.store import Store
from conftest import FakePublisher

ANALYSTS = {"alice": "alice-token-0123456789", "bob": "bob-token-0123456789"}
ALICE = {"Authorization": f"Bearer {ANALYSTS['alice']}"}
BOB = {"Authorization": f"Bearer {ANALYSTS['bob']}"}
QUESTION = "Why did the default rate change last month?"


@pytest.fixture
def make_service(app_db, semantic):
    """A replica: its own pools, checkpointer and service over the shared database."""
    built = []

    def make(model=None, publisher=None, **options) -> Service:
        saver, pool = checkpointer(app_db)
        model = model or ScriptedModel(rules={}, calls=[])
        workflow, graph = build(model, semantic, publisher or FakePublisher(), saver)
        service = Service(Store(app_db), workflow, graph, sweep_seconds=0.2, retry_seconds=0.1, **options)
        built.append((service, pool))
        return service

    yield make
    for service, pool in built:
        service.close()
        service.store.close()
        pool.close()


@pytest.fixture
def client(make_service, model, publisher):
    with TestClient(create_app(make_service(model, publisher), ANALYSTS)) as client:
        yield client


def ask(client, question=QUESTION, request_id=None, headers=ALICE):
    body = {"request_id": request_id or str(uuid.uuid4()), "question": question}
    return client.post("/v1/analyses", json=body, headers=headers)


def wait(client, analysis_id, *statuses):
    deadline = time.monotonic() + 30
    while True:
        row = client.get(f"/v1/analyses/{analysis_id}", headers=ALICE).json()
        if row["status"] in statuses:
            return row
        assert time.monotonic() < deadline, row
        time.sleep(0.05)


def decide(client, row, decision="approve", comment=None, headers=ALICE, **changes):
    body = {"gate": row["gate"]["gate"], "ref": row["gate"]["ref"], "decision": decision, "comment": comment}
    return client.post(f"/v1/analyses/{row['analysis_id']}/decisions", json=body | changes, headers=headers)


def test_a_question_is_answered_and_published_by_people(client, publisher, app_db):
    accepted = ask(client)
    assert accepted.status_code == 202, accepted.text
    analysis_id = accepted.json()["analysis_id"]
    for gate, who in (("plan", ALICE), ("insight", BOB), ("publish", ALICE)):
        row = wait(client, analysis_id, "waiting")
        assert row["gate"]["gate"] == gate == row["stage"]
        assert decide(client, row, headers=who).status_code == 202
    row = wait(client, analysis_id, "published")
    assert row["dashboard_url"] == "http://metabase.test/dashboard/7" and len(publisher.specs) == 1
    assert row["results"]["S02"]["sql"].startswith("SELECT") and row["insight"]["findings"]
    with psycopg.connect(app_db) as conn:
        query = "select gate, decision, decided_by from ops.analysis_decisions order by decision_id"
        assert conn.execute(query).fetchall() == [
            ("plan", "approve", "alice"),
            ("insight", "approve", "bob"),
            ("publish", "approve", "alice"),
        ]
    metrics = client.get("/metrics").text
    assert 'analytics_runs_total{status="published"}' in metrics
    assert 'analytics_model_tokens_total{kind="input",role="scope"}' in metrics
    assert 'analytics_stage_duration_seconds_count{stage="analyse"}' in metrics


def test_the_role_cannot_rewrite_history(app_db):
    with psycopg.connect(app_db, autocommit=True) as conn:
        for statement in (
            "delete from ops.analysis_decisions",
            "update ops.analysis_decisions set ref = ''",
            "delete from ops.analyses",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)


def test_post_is_idempotent_by_request_id(client, model):
    request_id = str(uuid.uuid4())
    first = ask(client, request_id=request_id)
    wait(client, first.json()["analysis_id"], "waiting")
    calls = len(model.calls)
    again = ask(client, request_id=request_id, headers=BOB)
    assert again.status_code == 202 and again.json()["analysis_id"] == first.json()["analysis_id"]
    assert again.json()["requested_by"] == "alice" and len(model.calls) == calls
    assert ask(client, "Another question?", request_id=request_id).status_code == 409


def test_a_decision_must_match_what_is_shown(client):
    row = wait(client, ask(client).json()["analysis_id"], "waiting")
    assert decide(client, row, ref="0" * 64).status_code == 409
    assert decide(client, row, gate="publish").status_code == 409
    assert decide(client, row, "edit").status_code == 422
    assert decide(client, row, headers={}).status_code == 401
    assert decide(client, row, "edit", "fewer steps").status_code == 202
    replay = decide(client, row, "edit", "fewer steps")
    assert replay.status_code == 202, replay.text
    edited = wait(client, row["analysis_id"], "waiting")
    assert edited["gate"]["ref"] != row["gate"]["ref"]
    assert decide(client, row).status_code == 409
    assert decide(client, edited, "reject", "not useful").status_code == 202
    assert wait(client, row["analysis_id"], "rejected")["gate"] is None
    assert decide(client, edited).status_code == 409


def test_clarify_is_answered_through_decisions(client):
    row = wait(client, ask(client, "Is the portfolio doing better?").json()["analysis_id"], "waiting")
    assert row["gate"]["gate"] == "clarify"
    assert decide(client, row).status_code == 422
    assert decide(client, row, comment="default rate, last month").status_code == 202
    assert wait(client, row["analysis_id"], "waiting")["gate"]["gate"] == "plan"


def test_probes_and_unknown_ids(client):
    assert client.get("/healthz").status_code == client.get("/readyz").status_code == 200
    assert client.get(f"/v1/analyses/{uuid.uuid4()}", headers=ALICE).status_code == 404


def test_a_replica_killed_mid_run_is_resumed_from_its_checkpoint(make_service, app_db, semantic_server):
    service = make_service()
    row = service.store.create(str(uuid.uuid4()), QUESTION, "alice")
    analysis_id = str(row["analysis_id"])
    here = Path(__file__).parent
    env = os.environ | {"PYTHONPATH": f"{here.parents[1]}{os.pathsep}{here}"}
    command = [sys.executable, str(here / "crash.py"), app_db, semantic_server(), analysis_id]
    assert subprocess.run(command, env=env, timeout=120).returncode == 9
    assert service.store.get(analysis_id)["status"] == "running"

    model = ScriptedModel(rules={}, calls=[])
    resumed = make_service(model)
    resumed.start()
    deadline = time.monotonic() + 30
    while resumed.store.get(analysis_id)["status"] == "running":
        assert time.monotonic() < deadline
        time.sleep(0.05)
    assert resumed.store.get(analysis_id)["gate"]["gate"] == "plan"
    # Scope, context and hypotheses came from the checkpoint.
    assert model.roles() == ["planner"]


def test_a_restart_resumes_an_approved_plan(make_service):
    first = ScriptedModel(rules={}, calls=[])
    one = make_service(first)
    row = one.store.create(str(uuid.uuid4()), QUESTION, "alice")
    analysis_id = str(row["analysis_id"])
    one.advance(analysis_id)
    gate = one.store.get(analysis_id)["gate"]
    one.store.decide(analysis_id, "plan", "approve", gate["ref"], None, "alice")
    second = ScriptedModel(rules={}, calls=[])
    two = make_service(second)
    two.advance(analysis_id)
    assert two.store.get(analysis_id)["gate"]["gate"] == "insight"
    assert second.roles() == ["analyst", "analyst", "insight"]


def test_two_replicas_never_run_the_same_analysis(make_service):
    entered, release = threading.Event(), threading.Event()

    def slow(data):
        entered.set()
        assert release.wait(20)
        return planner(data)

    models = [ScriptedModel(rules={"planner": slow}, calls=[]) for _ in range(2)]
    one, two = (make_service(model) for model in models)
    analysis_id = str(one.store.create(str(uuid.uuid4()), QUESTION, "alice")["analysis_id"])
    one.submit(analysis_id)
    assert entered.wait(20)
    with two.store.lease(analysis_id) as held:
        assert not held
    two.start()
    time.sleep(1)
    release.set()
    deadline = time.monotonic() + 30
    while one.store.get(analysis_id)["status"] == "running":
        assert time.monotonic() < deadline
        time.sleep(0.05)
    assert models[0].roles().count("planner") == 1 and models[1].calls == []


def test_a_run_that_keeps_failing_is_stopped(make_service):
    def broken(data):
        raise ConnectionError("model is down")

    service = make_service(ScriptedModel(rules={"hypothesis": broken}, calls=[]))
    analysis_id = str(service.store.create(str(uuid.uuid4()), QUESTION, "alice")["analysis_id"])
    service.start()
    deadline = time.monotonic() + 30
    while service.store.get(analysis_id)["status"] == "running":
        assert time.monotonic() < deadline
        time.sleep(0.05)
    row = service.store.get(analysis_id)
    assert row["status"] == "stopped" and "failed 3 times" in row["stop_reason"]


def test_weak_tokens_are_refused(make_service):
    with pytest.raises(RuntimeError, match="16"):
        create_app(make_service(), {"alice": "short"})
