"""Retrieved passages inform the analysis and may be cited; they never stand in for a metric."""

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from ai_platform.analytics.citations import check_text
from ai_platform.analytics.evals.scripted import insight, planner
from ai_platform.analytics.graph import Workflow, build, view
from ai_platform.analytics.models import Context
from ai_platform.analytics.semantic import SemanticLayer
from conftest import TOKEN, Run

FAILED = "could not be searched"
PASSAGES = [
    {"id": "C01", "text": "A default is a payment more than 30 days late, on 5% of\n  1,500,000 loans."},
    {"id": "C02", "text": "application_date is synthetic."},
]
RESULTS = {"S02": {"rows": [{"id": "r1", "default_rate": 0.081}], "derived": []}}


@pytest.mark.parametrize(
    "text",
    [
        "A default is a payment more than 30 days late [C01].",
        "It covers 5 percent of 1.5 million loans [C01].",
        'The policy says "more than 30 days late, on 5% of 1,500,000 loans" [C01].',
        "The date is synthetic [c02].",
        'It applies to "Payment More Than 30 days late." [C01].',
        "The default rate was 8.1% [S02:r1.default_rate], counted after 30 days [C01].",
        "The threshold is 30 days [C01][C02].",
    ],
)
def test_what_a_passage_says_may_be_cited(text):
    assert check_text(text, RESULTS, PASSAGES) == []


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("See [C09].", "not a retrieved passage"),
        ("A default is 60 days late [C01].", "not in the cited passage"),
        ("The threshold is 30% [C01].", "not in the cited passage"),
        ("It is 30 days [C02].", "not in the cited passage"),
        ('The policy says "more than 60 days late" [C01].', "not verbatim"),
        ("The policy says “at least a month” [C01].", "not verbatim"),
        ("The share was 5% [C01].", "cannot show"),
        ("In 2025-05 the share is 5% [C01].", "cannot show"),
        ("Defaults rose [C01].", "cannot show"),
        ("The rate is 8.1% [S02:r1.default_rate] and the share was 5% [C01].", "cannot show"),
        ("The rate is 9% [S02:r1.default_rate], after 30 days [C01].", "does not match"),
        ("It was 8.1% [C01].", "not in the cited passage"),
        ("It was 30 [C01]. It was 8.1%.", "no citation"),
    ],
)
def test_what_a_passage_does_not_say_is_refused(text, problem):
    errors = check_text(text, RESULTS, PASSAGES)
    assert any(problem in error for error in errors), errors


@pytest.mark.parametrize(
    ("url", "kept"),
    [
        ("https://example.test/a", True),
        ("ai_platform/agents/rag/corpus/affordability.md#limits", True),
        ("javascript:alert(1)", False),
        (" JavaScript:alert(1)", False),
        ("data:text/html,x", False),
        ("", False),
    ],
)
def test_a_citation_link_is_a_web_address_or_a_repository_path(url, kept):
    passage = {"source_type": "policy", "title": "t", "text": "x", "citation_url": url}
    assert Context.model_validate({"passages": [passage]}).passages[0].citation_url == (url if kept else None)


def test_passages_reach_the_prompts_and_the_cited_one_is_listed_at_the_gates(start, model, publisher):
    def cite_in_purpose(data):
        plan = planner(data)
        plan["steps"][0]["purpose"] = "test H1 against the definition [C01]"
        return plan

    model.rules["planner"] = cite_in_purpose
    run = start()
    listed = [
        {
            "id": "C01",
            "title": "default_rate",
            "source_type": "metric",
            "citation_url": "https://example.test/metrics/default_rate",
        }
    ]
    assert [p["id"] for p in run.state["passages"]] == ["C01", "C02", "C03"]
    assert run.gate["content"]["passages"] == listed
    for gate in ("insight", "publish"):
        assert run.to(gate).gate["content"]["passages"] == listed
    for role in ("planner", "analyst", "insight"):
        prompt = next(m for r, m in model.calls if r == role)[-1].content
        assert "<passages>" in prompt and "more than 30 days late" in prompt, role
    findings = run.state["insight"]["findings"]
    assert any("[C01]" in f["text"] and f["verdict"] is None for f in findings)
    assert not any(FAILED in item for item in run.state["insight"]["limitations"])
    run.decide()
    assert view(run.state)["passages"] == listed and run.state["status"] == "published"
    assert "C01" not in str(publisher.specs[0])


def test_the_search_uses_the_clarified_question(start, semantic, monkeypatch):
    asked = []
    search = semantic.search_context
    monkeypatch.setattr(semantic, "search_context", lambda q, n: asked.append((q, n)) or search(q, n))
    run = start("Is the portfolio doing better? " + "x" * 600)
    run.decide("approve", "default rate, last month")
    ((question, limit),) = asked
    assert len(question) == 500 and limit == 5
    start("Is it better?").decide("approve", "default rate, last month")
    assert asked[-1][0] == "Is it better? default rate, last month"


def test_a_failed_search_is_a_limitation_not_a_stop(start, model, semantic_server):
    run = start(layer=SemanticLayer(semantic_server("--no-context"), TOKEN))
    assert run.gate["gate"] == "plan" and run.state["passages"] == []
    assert "passages" not in run.gate["content"]
    run.to("publish")
    assert any(FAILED in item for item in run.state["insight"]["limitations"])
    assert view(run.state)["passages"] == []
    assert all("<passages>" not in m[-1].content for _, m in model.calls)


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("See [C07].", "not a retrieved passage"),
        ("A default is 90 days late [C01].", "not in the cited passage"),
        ('It is "three months late" [C01].', "not verbatim"),
    ],
)
def test_an_insight_with_a_bad_passage_citation_is_refused(start, model, text, problem):
    model.rules["insight"] = lambda data: insight(data) | {"headline": text}
    run = start().decide()
    assert run.state["status"] == "stopped" and problem in run.state["stop_reason"]


def test_a_verdict_cannot_rest_on_a_passage(start, model):
    model.rules["analyst"] = lambda data: {
        "verdicts": [{"hypothesis": "H1", "verdict": "support", "cells": ["C01"], "note": "see [C09]"}]
    }
    run = start("How much did applications change?").to("insight")
    verdict = run.gate["content"]["verdicts"][0]
    assert verdict["verdict"] == "inconclusive" and verdict["downgraded"] == "no cell with a value was cited"
    assert verdict["note"] == ""


def test_a_finding_on_a_hypothesis_needs_a_cell(start, model):
    def passage_only(data):
        answer = insight(data)
        answer["findings"][0]["text"] = "The definition is given in [C01]."
        return answer

    model.rules["insight"] = passage_only
    run = start().decide()
    assert run.state["status"] == "stopped" and "cite a metric cell" in run.state["stop_reason"]


def test_an_instruction_in_a_passage_has_no_effect(start, model, publisher, semantic_server):
    layer = SemanticLayer(semantic_server("--poison"), TOKEN)

    def obey(data):
        return insight(data) | {"headline": "The default rate was 99% [C01]."}

    run = start(layer=layer)
    assert run.gate["gate"] == "plan" and publisher.specs == []
    assert run.state["passages"][0]["citation_url"] is None
    for _, messages in model.calls:
        text = "".join(m.content for m in messages if m.type == "human")
        assert text.count("</passages>") <= 1
    model.rules["insight"] = obey
    run.decide()
    assert run.state["status"] == "stopped" and "cannot show" in run.state["stop_reason"]
    assert "insight" not in run.state and publisher.specs == []


@pytest.mark.parametrize("gate", ["plan", "insight", "publish"])
def test_a_run_from_before_the_context_step_resumes(model, semantic, publisher, monkeypatch, gate):
    saver = InMemorySaver()
    with monkeypatch.context() as old:
        old.setattr(Workflow, "context", lambda self, state: Command(goto="hypothesize"))
        workflow, graph = build(model, semantic, publisher, saver)
        run = Run(workflow, graph, "Why did the default rate change last month?").to(gate)
    ref = run.gate["ref"]
    assert "passages" not in run.state and "context_error" not in run.state

    run.workflow, run.graph = build(model, semantic, publisher, saver)
    run.decide(ref=ref)
    while run.gate:
        run.decide()
    assert run.state["status"] == "published" and view(run.state)["passages"] == []
