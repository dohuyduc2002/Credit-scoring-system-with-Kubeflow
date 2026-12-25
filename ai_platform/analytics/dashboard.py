"""The dashboard spec, in the format of data_platform/bi/metabase/dashboard.yaml, and its publisher."""

import hashlib
import json
import os

from ai_platform.analytics.citations import CAUSAL, NUMBER
from ai_platform.analytics.models import DashboardDraft
from ai_platform.analytics.settings import require

WAREHOUSE = "Credit warehouse"
COLLECTION = "Analyses"


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def _title(text: str, fallback: str) -> str:
    """Titles carry no figures or causes: nothing checks them against a cell."""
    text = " ".join(text.split())[:80]
    return fallback if not text or NUMBER.search(text) or CAUSAL.search(text) else text


def _axis(column: str) -> str:
    """metric_time__month is "Month", application__name_income_type "Name income type"."""
    return column.rpartition("__")[2].replace("_", " ").capitalize()


def _display(wanted: str, evidence: dict) -> str:
    fits = {
        "table": True,
        "scalar": len(evidence["rows"]) == 1,
        "line": bool(evidence["time_column"]),
        "bar": bool(evidence["time_column"] or evidence["segment_columns"]),
        "row": bool(evidence["segment_columns"]) and not evidence["time_column"],
    }
    return wanted if fits[wanted] else "table"


def build_spec(
    draft: DashboardDraft, plan: list[dict], results: dict, analysis_id: str, labels: dict[str, str]
) -> dict:
    """`labels` maps metric names to the names people read on the axes."""
    steps = {step["id"]: step for step in plan}
    cards = [card for card in draft.cards if card.step in steps and results[card.step].get("sql")]
    if not cards:
        raise ValueError("the dashboard draft names no step with a result")
    questions, names = [], set()
    for number, card in enumerate(cards[: len(steps)]):
        step, evidence = steps[card.step], results[card.step]
        name = _title(card.title, f"{card.step} {', '.join(step['query']['metrics'])}")
        if name in names:
            name = f"{name} ({card.step})"
        names.add(name)
        display = _display(card.display, evidence)
        question = {
            "name": name,
            "display": display,
            "position": [6 * (number // 2), 12 * (number % 2), 12, 6],
            "sql": evidence["sql"],
        }
        dimensions = [c for c in [evidence["time_column"], *evidence["segment_columns"]] if c]
        if display in ("line", "bar", "row"):
            metric = next(m for m in step["query"]["metrics"] if m in evidence["columns"])
            question["visualization_settings"] = {
                "graph.dimensions": dimensions[:2],
                "graph.metrics": [metric],
                "graph.x_axis.title_text": _axis(dimensions[0]),
                "graph.y_axis.title_text": labels.get(metric, metric),
            }
        questions.append(question)
    return {
        "database": WAREHOUSE,
        "collection": {"name": COLLECTION, "description": "Approved analyses."},
        "dashboard": {
            "name": f"{_title(draft.title, 'Analysis')} [{analysis_id}]",
            "description": f"Analysis {analysis_id}, approved before publishing.",
        },
        "questions": questions,
    }


class MetabasePublisher:
    """Thin adapter over the platform's publisher, signed in as analytics-publisher."""

    def __init__(self, url: str, email: str, password: str, public_url: str | None = None) -> None:
        self.url, self.email, self.password = url, email, password
        self.public_url = (public_url or url).rstrip("/")

    def publish(self, spec: dict) -> dict:
        from data_platform.bi.metabase.provision import Metabase, publish_dashboard

        client = Metabase(self.url)
        client.sign_in(self.email, self.password)
        published = publish_dashboard(client, spec, spec["database"], spec["collection"]["name"])
        return {
            "dashboard_id": published["dashboard_id"],
            "url": self.public_url + published["url_path"],
        }


def publisher_from_env() -> MetabasePublisher:
    return MetabasePublisher(
        require("METABASE_URL"),
        require("METABASE_PUBLISHER_EMAIL"),
        require("METABASE_PUBLISHER_PASSWORD"),
        os.environ.get("METABASE_PUBLIC_URL"),
    )
