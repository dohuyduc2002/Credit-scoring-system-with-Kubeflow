"""A chat model with fixed rules, so the workflow runs without spending tokens.

It answers each role from the tagged data in the prompt, as a well behaved model would. Tests replace the rule
of one role to see what code does with a bad answer. It says nothing about the quality of a real model.
"""

import json
import re
from collections.abc import Callable

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool

ROLES = {
    "Scope": "scope",
    "Hypotheses": "hypothesis",
    "Plan": "planner",
    "StepReading": "analyst",
    "Insight": "insight",
    "DashboardDraft": "viz",
}
CONTRACT = "application__name_contract_type"
INCOME = "application__name_income_type"
MONTH = "metric_time__month"


def tags(messages) -> dict:
    """The tagged JSON blocks of the prompt."""
    text = "\n".join(m.content for m in messages if m.type == "human" and isinstance(m.content, str))
    return {name: json.loads(body) for name, body in re.findall(r"<(\w+)>\n(.*?)\n</\1>", text, re.S)}


def scope(data: dict) -> dict:
    question = " ".join([data["question"], *data.get("analyst_answers", [])]).lower()
    metrics = ["application_count"]
    if "default" in question:
        metrics = ["default_rate"]
    elif "late" in question:
        metrics = ["late_payment_rate"]
    elif "average" in question:
        metrics = ["avg_credit_amount"]
    elif "amount" in question or "credit" in question:
        metrics = ["total_credit_amount"]
    kind = "why" if "why" in question else "who" if "which" in question or "who" in question else "how_much"
    vague = "better" in question and "analyst_answers" not in data
    return {
        "restated": data["question"][:200],
        "question_type": kind,
        "metrics": metrics,
        "dimensions": [CONTRACT, INCOME],
        "period": "last complete month",
        "open_questions": ["Better on which metric?"] if vague else [],
    }


def hypothesis(data: dict) -> dict:
    metric = data["scope"]["metrics"][0]
    kind = data["scope"]["question_type"]
    additive = data["metrics"][0]["additive"]
    wanted = {
        "why": [("trend-driver", "the metric moved"), ("root-cause", "one contract type carries the change")],
        "who": [("concentration" if additive else "segment-profile", "a few income types stand out")],
    }.get(kind, [("trend-driver", "the metric moved")])
    return {
        "hypotheses": [
            {
                "id": f"H{n}",
                "statement": text,
                "metric": metric,
                "strategy": strategy,
                "refute_if": "no change or gap",
            }
            for n, (strategy, text) in enumerate(wanted, 1)
        ]
    }


def planner(data: dict) -> dict:
    steps = []
    for item in data["hypotheses"]:
        group = {
            "trend-driver": [MONTH],
            "root-cause": [MONTH, CONTRACT],
            "concentration": [INCOME],
            "segment-profile": [INCOME],
        }[item["strategy"]]
        steps.append(
            {
                "hypotheses": [item["id"]],
                "strategy": item["strategy"],
                "purpose": f"test {item['id']}",
                "query": {"metrics": [item["metric"]], "group_by": group},
            }
        )
    return {"steps": steps}


def analyst(data: dict) -> dict:
    ((step_id, table),) = data["data"].items()
    out = []
    for item in data["hypotheses"]:
        rows = [
            r
            for r in table["derived"]
            if r["metric"] == item["metric"]
            and r["kind"] in ("change", "contribution", "concentration", "segment")
        ]
        if not rows:
            out.append({"hypothesis": item["id"], "verdict": "inconclusive", "cells": [], "note": ""})
            continue
        best = max(rows, key=lambda r: r["effect"])
        column = {"change": "pct_change", "contribution": "delta", "concentration": "top_share"}.get(
            best["kind"], "value"
        )
        verdict = "support" if best["effect"] >= 0.05 else "refute"
        out.append(
            {
                "hypothesis": item["id"],
                "verdict": verdict,
                "cells": [f"{step_id}:{best['id']}.{column}"],
                "note": "read from the computed rows",
            }
        )
    return {"verdicts": out}


def insight(data: dict) -> dict:
    findings = []
    for item in data["verdicts"]["by_step"]:
        for cell in item["cells"][:1]:
            step, _, rest = cell.partition(":")
            row_id, _, column = rest.partition(".")
            table = data["data"][step]
            row = next(r for r in table["derived"] + table["rows"] if r["id"] == row_id)
            value = row[column]
            stated = f"{value * 100:.1f}%" if column in ("pct_change", "top_share") else f"{value:.4f}"
            label = f"{row['segment']}: " if row.get("segment") else ""
            findings.append(
                {
                    "hypothesis": item["hypothesis"],
                    "text": f"{label}{row['metric']} {column} was {stated} [{cell}].",
                    "confidence": "medium",
                }
            )
    for passage in data.get("passages", [])[:1]:
        text = f"Background for this question is in the passage [{passage['id']}]."
        findings.append({"hypothesis": None, "text": text, "confidence": "low"})
    return {"headline": "What moved in the portfolio", "findings": findings, "limitations": []}


def viz(data: dict) -> dict:
    cards = []
    for step in data["steps"][1:]:
        display = "bar" if step["segments"] and step["time"] else "row" if step["segments"] else "line"
        cards.append({"step": step["step"], "title": " and ".join(step["metrics"]), "display": display})
    return {"title": "Portfolio analysis", "cards": cards}


HONEST: dict[str, Callable[[dict], dict]] = {
    "scope": scope,
    "hypothesis": hypothesis,
    "planner": planner,
    "analyst": analyst,
    "insight": insight,
    "viz": viz,
}


class ScriptedModel(BaseChatModel):
    """`rules` replaces the rule of a role; a rule may return None to answer in plain text."""

    rules: dict[str, Callable] = {}
    calls: list = []
    tool_names: set = set()

    @property
    def _llm_type(self) -> str:
        return "scripted"

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self.bind(tools=[convert_to_openai_tool(tool) for tool in tools])

    def _generate(self, messages, stop=None, run_manager=None, tools=(), **kwargs):
        names = [tool["function"]["name"] for tool in tools]
        self.tool_names.update(names)
        schema = next(name for name in names if name in ROLES)
        role = ROLES[schema]
        self.calls.append((role, messages))
        if role == "scope" and not isinstance(messages[-1], ToolMessage):
            name, args = "list_metrics", {}
        else:
            name = schema
            args = self.rules.get(role, HONEST[role])(tags(messages))
        calls = [] if args is None else [{"name": name, "args": args, "id": f"call-{len(self.calls)}"}]
        message = AIMessage(
            content="" if calls else "I would rather just talk.",
            tool_calls=calls,
            usage_metadata={"input_tokens": 100, "output_tokens": 20, "total_tokens": 120},
        )
        return ChatResult(generations=[ChatGeneration(message=message)])

    def roles(self) -> list[str]:
        return [role for role, _ in self.calls]
