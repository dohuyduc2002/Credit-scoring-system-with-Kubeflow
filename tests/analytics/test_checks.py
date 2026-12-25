"""Citations, titles, arithmetic and the publisher adapter, without a model."""

import pytest

from ai_platform.analytics.checks import validate_step
from ai_platform.analytics.citations import check_text
from ai_platform.analytics.dashboard import MetabasePublisher, build_spec
from ai_platform.analytics.models import Card, DashboardDraft, StepReading
from ai_platform.analytics.settings import load_policy
from ai_platform.analytics.skills import load_skills
from ai_platform.analytics.stats import complete, last_complete_month, statistics
from ai_platform.analytics.verdicts import judge
from data_platform.bi.metabase.provision import Metabase

RESULTS = {
    "S02": {
        "rows": [{"id": "r1", "metric_time__month": "2025-05-01", "default_rate": 0.08149, "n": 1234}],
        "derived": [
            {"id": "d1", "delta": -0.021, "pct_change": -0.2045, "total": 1234567.0, "segment": "Band 3"}
        ],
        "sql": "select 1",
    }
}


@pytest.mark.parametrize(
    "text",
    [
        "The default rate was 8.1% [S02:r1.default_rate] in 2025-05.",
        "In May 2025 it was 0.081 [S02:r1.default_rate] on 1,234 applications [S02:r1.n].",
        "It fell by 2.1 percentage points [S02:d1.delta].",
        "It fell 20% [S02:d1.pct_change], to about 1.2 million [S02:d1.total].",
        "Band 3 is the segment to check.",
    ],
)
def test_grounded_text_passes(text):
    assert check_text(text, RESULTS) == []


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("The default rate was 9.1% [S02:r1.default_rate].", "does not match"),
        ("The default rate was 8.1%.", "no citation"),
        ("It was 8.1% and then 8.1% [S02:r1.default_rate].", "no citation"),
        ("It rose by 2.1 percentage points [S02:d1.delta].", "does not match"),
        ("It was 8.1% [S09:r1.default_rate].", "not a result cell"),
        ("It was high in 2031-01.", "no citation"),
        ("It doubled because cash loans grew.", "claims a cause"),
    ],
)
def test_ungrounded_text_is_refused(text, problem):
    assert any(problem in error for error in check_text(text, RESULTS)), check_text(text, RESULTS)


def test_periods_are_complete_only_inside_the_data():
    catalog = {"data_from": "2024-01-01", "data_to": "2025-06-15"}
    assert last_complete_month(catalog) == "2025-05"
    assert last_complete_month(catalog | {"data_to": "2025-06-30"}) == "2025-06"
    assert complete("2025-05-01", "month", catalog, {})
    assert not complete("2025-06-01", "month", catalog, {})
    assert not complete("2025-04-01", "quarter", catalog, {})
    assert not complete("2025-05-01", "month", catalog, {"end_date": "2025-05-20"})


def test_a_rise_from_zero_has_no_percentage_and_old_months_are_named():
    """Late payments go 0 to 0.2 in the newest months the server still shows."""
    count = {
        "name": "installment_count",
        "type": "simple",
        "additive": True,
        "count_metric": "installment_count",
    }
    rate = {
        "name": "late_payment_rate",
        "type": "simple",
        "additive": False,
        "count_metric": "installment_count",
    }
    catalog = {"data_from": "2024-01-01", "data_to": "2025-06-15", "metrics": [count, rate]}
    query = {"metrics": ["late_payment_rate", "installment_count"], "group_by": ["metric_time__month"],
             "filters": [], "start_date": None, "end_date": None, "limit": 1000}  # fmt: skip
    rows = [
        {"metric_time__month": "2024-11-01", "late_payment_rate": 0.0, "installment_count": 100},
        {"metric_time__month": "2024-12-01", "late_payment_rate": 0.2, "installment_count": 100},
    ]
    result = {"columns": list(rows[0]), "rows": rows, "sql": "", "ran_at": ""}
    evidence = statistics(query, result, catalog, load_policy())
    assert evidence["derived"][0]["pct_change"] is None

    step = {"id": "S02", "hypotheses": ["H1"], "query": query}
    reading = StepReading(
        verdicts=[{"hypothesis": "H1", "verdict": "refute", "cells": ["S02:d1.pct_change"], "note": ""}]
    )
    verdict = judge(reading, step, {"S02": evidence}, {"H1": "late_payment_rate"}, load_policy())[0]
    assert (verdict["verdict"], verdict["cells"]) == ("inconclusive", [])

    class Total:
        def query(self, _):
            return {"rows": [{"late_payment_rate": 0.1, "installment_count": 200}]}

    findings = validate_step(step, evidence, catalog, Total(), load_policy())
    assert [f["message"] for f in findings] == [
        "S02: the newest month it can compare is 2024-12, not 2025-05"
    ]


def test_titles_carry_no_figures_and_charts_fit_the_data():
    plan = [{"id": "S02", "query": {"metrics": ["default_rate"]}}]
    results = {
        "S02": {
            "rows": [{}, {}],
            "sql": "select 1",
            "time_column": None,
            "segment_columns": [],
            "columns": ["default_rate"],
        }
    }
    draft = DashboardDraft(title="Up 40%", cards=[Card(step="S02", title="Fell due to x", display="line")])
    spec = build_spec(draft, plan, results, "abc", {})
    assert spec["dashboard"]["name"] == "Analysis [abc]"
    assert (spec["questions"][0]["name"], spec["questions"][0]["display"]) == ("S02 default_rate", "table")
    with pytest.raises(ValueError):
        build_spec(DashboardDraft(title="x", cards=[]), plan, results, "abc", {})


def test_axes_are_titled_with_the_names_people_read():
    plan = [{"id": "S02", "query": {"metrics": ["default_rate"]}}]
    results = {"S02": {"rows": [{}, {}], "sql": "select 1", "time_column": "metric_time__month",
                       "segment_columns": [], "columns": ["metric_time__month", "default_rate"]}}  # fmt: skip
    draft = DashboardDraft(title="x", cards=[Card(step="S02", title="Rate", display="line")])
    spec = build_spec(draft, plan, results, "abc", {"default_rate": "Default rate"})
    settings = spec["questions"][0]["visualization_settings"]
    assert settings["graph.x_axis.title_text"] == "Month"
    assert settings["graph.y_axis.title_text"] == "Default rate"


def test_publishing_twice_updates_one_dashboard(monkeypatch):
    """The platform's own publish_dashboard, against an in-memory Metabase API."""
    store = {"card": [], "dashboard": []}

    def request(self, method, path, body=None):
        if path == "/api/database":
            return {"data": [{"id": 1, "name": "Credit warehouse"}]}
        if path == "/api/collection":
            return [{"id": 2, "name": "Analyses"}]
        if "/items" in path:
            return {"data": [item | {"model": kind} for kind, items in store.items() for item in items]}
        kind, _, key = path.removeprefix("/api/").partition("/")
        if method == "POST":
            store[kind].append(body | {"id": len(store[kind]) + 1, "dashcards": []})
            return store[kind][-1]
        item = next(i for i in store[kind] if i["id"] == int(key))
        if method == "PUT":
            item |= body
        return item

    monkeypatch.setattr(Metabase, "request", request)
    monkeypatch.setattr(Metabase, "sign_in", lambda self, email, password: None)
    plan = [{"id": "S02", "query": {"metrics": ["default_rate"]}}]
    results = {"S02": {"rows": [{}], "sql": "select 1", "time_column": None, "segment_columns": [],
                       "columns": ["default_rate"]}}  # fmt: skip
    draft = DashboardDraft(title="Default rate", cards=[Card(step="S02", title="Rate", display="scalar")])
    spec = build_spec(draft, plan, results, "abc", {})
    publisher = MetabasePublisher("http://metabase:3000", "p@example.com", "x", "https://bi.example.com/")
    first = publisher.publish(spec)
    assert first == publisher.publish(spec)
    assert first == {"dashboard_id": 1, "url": "https://bi.example.com/dashboard/1"}
    assert [len(store["card"]), len(store["dashboard"])] == [1, 1]


def test_skills_disclose_names_before_bodies():
    skills = load_skills()
    assert {
        "trend-driver",
        "segment-profile",
        "root-cause",
        "concentration",
        "credit-domain",
        "chart-choice",
    } == set(skills)
    assert all(skill.description and skill.body for skill in skills.values())
