"""The graph end to end against the fake semantic layer: stages, gates and what code computes."""

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from ai_platform.analytics.semantic import QueryRefused, SemanticLayer
from conftest import TOKEN


def test_a_why_question_reaches_publish_with_cited_numbers(start, model, publisher):
    run = start()
    assert run.gate["gate"] == "plan", run.state.get("stop_reason")
    steps = run.gate["content"]["steps"]
    assert [s["strategy"] for s in steps] == ["profiling", "trend-driver", "root-cause"]
    assert steps[2]["query"]["metrics"] == ["default_rate", "labelled_application_count"]
    run.to("insight")
    profile = run.state["results"]["S01"]["derived"][0]
    assert (profile["last_complete_month"], profile["missing_months"]) == ("2025-05", [])
    derived = [d for d in run.state["results"]["S03"]["derived"] if d["metric"] == "default_rate"]
    contributions = [d for d in derived if d["kind"] == "contribution"]
    total = next(d for d in derived if d["kind"] == "total_change")
    assert (total["previous_period"], total["current_period"]) == ("2025-04-01", "2025-05-01")
    assert abs(sum(c["mix_effect"] + c["rate_effect"] for c in contributions) - total["delta"]) < 1e-9
    assert [f["severity"] for f in run.state["findings"] if f["severity"] == "critical"] == []
    insight = run.gate["content"]["insight"]
    assert insight["verdicts"] == {"H1": "support", "H2": "support"}
    assert any("synthetic" in item for item in insight["limitations"])
    run.to("publish")
    assert publisher.specs == []
    spec = run.gate["content"]["spec"]
    assert run.id in spec["dashboard"]["name"] and spec["collection"]["name"] == "Analyses"
    assert [q["sql"] for q in spec["questions"]] == [run.state["results"][s]["sql"] for s in ("S02", "S03")]
    run.decide()
    assert run.state["status"] == "published" and publisher.specs == [spec]
    assert run.state["receipt"]["approved_by"] == "alice" and run.state["receipt"]["digest"]
    assert {"scope", "hypothesis", "planner", "analyst", "insight", "viz"} == set(model.roles())


def test_small_groups_are_reported_and_cannot_support(start, model):
    from ai_platform.analytics.evals.scripted import analyst

    def cite_students(data):
        answer = analyst(data)
        ((step, table),) = data["data"].items()
        rare = next((d for d in table["derived"] if d.get("segment") == "Unemployed"), None)
        if rare:
            answer["verdicts"][0] |= {"verdict": "support", "cells": [f"{step}:{rare['id']}.value"]}
        return answer

    model.rules["analyst"] = cite_students
    run = start("Which income types have the highest default rate?").to("insight")
    verdict = run.gate["content"]["verdicts"][0]
    assert verdict["verdict"] == "inconclusive" and "30 records" in verdict["downgraded"]
    messages = " ".join(run.gate["content"]["insight"]["limitations"])
    assert "fewer than 30 records" in messages and "suppressed" in messages
    assert "known outcome" in messages


def test_an_effect_below_the_threshold_is_not_support(start, model):
    from ai_platform.analytics.evals.scripted import planner

    def flat_months(data):
        plan = planner(data)
        plan["steps"][0]["query"] |= {"end_date": "2025-04-30"}
        return plan

    model.rules["planner"] = flat_months
    model.rules["analyst"] = lambda data: {
        "verdicts": [
            {
                "hypothesis": "H1",
                "verdict": "support",
                "cells": [f"{next(iter(data['data']))}:d1.pct_change"],
                "note": "up 500 percent because of a campaign",
            }
        ]
    }
    run = start("How much did applications change?").to("insight")
    verdict = run.gate["content"]["verdicts"][0]
    assert verdict["verdict"] == "inconclusive" and "below 5%" in verdict["downgraded"]
    assert verdict["note"] == ""


def test_an_ambiguous_question_stops_at_clarify(start, model):
    run = start("Is the portfolio doing better?")
    assert run.gate["gate"] == "clarify" and run.gate["content"]["questions"]
    run.decide("approve", "default rate, last month")
    assert run.gate["gate"] == "plan" and run.state["clarifications"] == ["default rate, last month"]


def test_every_gate_can_reject(start, publisher):
    for gate, question in (
        ("clarify", "Is it better?"),
        ("plan", "Why did default change?"),
        ("insight", "Why did default change?"),
        ("publish", "Why did default change?"),
    ):
        run = start(question).to(gate).decide("reject", "no")
        assert run.state["status"] == "rejected" and run.gate is None, gate
    assert publisher.specs == []


def test_an_edit_reruns_the_stage_with_the_comment_and_returns_to_the_gate(start, model):
    run = start()
    for gate, role in (("plan", "planner"), ("insight", "insight"), ("publish", "viz")):
        run.to(gate)
        first, before = run.gate["ref"], model.roles().count(role)
        run.decide("edit", f"please adjust {gate}")
        assert run.gate["gate"] == gate and run.gate["ref"] != first
        assert model.roles().count(role) == before + 1
        prompt = [m for r, m in model.calls if r == role][-1][-1].content
        assert f"please adjust {gate}" in prompt


def test_a_failed_publish_returns_to_the_gate_and_can_be_approved_again(start, publisher, monkeypatch):
    working = publisher.publish

    def refuse(spec):
        raise ConnectionError("password=hunter2 at metabase.internal")

    monkeypatch.setattr(publisher, "publish", refuse)
    run = start().to("publish")
    first = run.gate["ref"]
    run.decide()
    assert run.gate["gate"] == "publish" and run.gate["ref"] != first
    assert run.gate["content"]["last_error"] == "ConnectionError: publishing failed"
    assert run.state["status"] == "running" and not run.state.get("receipt")
    monkeypatch.setattr(publisher, "publish", working)
    run.decide()
    assert run.state["status"] == "published" and len(publisher.specs) == 1
    assert run.state["publish_error"] is None


def test_a_stale_ref_does_not_pass_a_gate(start):
    run = start()
    ref = run.gate["ref"]
    run.decide("edit", "again")
    run.decide("approve", ref=ref)
    assert run.gate["gate"] == "plan" and run.state["decisions"][-1]["decision"] == "edit"


def test_an_invalid_plan_is_repaired(start, model):
    from ai_platform.analytics.evals.scripted import planner

    def repairs(data):
        plan = planner(data)
        if "refused_because" not in data:
            plan["steps"][0]["query"] = {"metrics": ["profit"], "group_by": ["code_gender"]}
        return plan

    model.rules["planner"] = repairs
    run = start()
    assert run.gate["gate"] == "plan" and model.roles().count("planner") == 2
    assert "unknown metrics ['profit']" in [m for r, m in model.calls if r == "planner"][-1][-1].content


def test_a_plan_that_stays_invalid_stops_the_run(start, model):
    model.rules["planner"] = lambda data: {
        "steps": [
            {
                "hypotheses": ["H1"],
                "strategy": "trend-driver",
                "purpose": "x",
                "query": {
                    "metrics": ["default_rate"],
                    "group_by": ["application__code_gender"],
                    "filters": [{"dimension": "sql", "values": ["1; drop table"]}],
                    "limit": 5000,
                },
            }
        ]
    }
    run = start()
    assert run.state["status"] == "stopped" and run.gate is None
    reason = run.state["stop_reason"]
    assert "cannot group" in reason and "cannot filter" in reason and "limit is 1 to 1000" in reason
    assert model.roles().count("planner") == 3


def test_a_model_that_never_answers_in_the_schema_stops_the_run(start, model):
    model.rules["hypothesis"] = lambda data: None
    run = start()
    assert run.state["status"] == "stopped" and "Hypotheses" in run.state["stop_reason"]
    assert model.roles().count("hypothesis") == 3


def test_a_wrong_total_is_caught_and_stops_after_two_reruns(start, model, semantic_server):
    run = start(layer=SemanticLayer(semantic_server("--skew-total"), TOKEN)).decide()
    assert run.state["status"] == "stopped" and "the total is" in run.state["stop_reason"]
    # The first run and two reruns of each step.
    assert run.state["attempts"] == {"S01": 2, "S02": 2, "S03": 2}
    assert model.roles().count("analyst") == 6 and "insight" not in model.roles()


def test_a_blocked_strategy_is_shown_and_not_planned(start, model):
    run = start("Why did late payments change?")
    content = run.gate["content"]
    assert [b["strategy"] for b in content["blocked"]] == ["root-cause"]
    assert content["blocked"][0]["missing"] == ["segment"]
    assert [s["strategy"] for s in content["steps"]] == ["profiling", "trend-driver"]


def test_a_refused_query_keeps_the_error_code(semantic):
    query = {"metrics": ["application_count"], "group_by": ["metric_time__month"], "limit": 2}
    with pytest.raises(QueryRefused, match="limit_exceeded"):
        semantic.query(query)


def test_a_refused_insight_is_repaired(start, model):
    from ai_platform.analytics.evals.scripted import insight

    def wrong_once(data):
        answer = insight(data)
        if "refused_because" not in data:
            answer["findings"][0]["text"] = "it was 12345 [S02:d1.pct_change]"
        return answer

    model.rules["insight"] = wrong_once
    run = start().to("insight")
    assert model.roles().count("insight") == 2 and run.gate["content"]["insight"]["findings"]


def test_the_terminal_run_asks_at_each_gate(model, semantic, publisher, monkeypatch, capsys):
    from ai_platform.analytics.__main__ import run
    from ai_platform.analytics.graph import build

    answers = iter(["a", "e", "shorter", "a", "a"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(answers))
    workflow, graph = build(model, semantic, publisher, InMemorySaver())
    state = run(graph, workflow, "Why did the default rate change last month?")
    assert state["status"] == "published" and len(publisher.specs) == 1
    assert "=== gate: insight ===" in capsys.readouterr().out
