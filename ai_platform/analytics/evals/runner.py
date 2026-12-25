"""Run the golden cases through the workflow and list what each one misses."""

from pathlib import Path

import yaml
from langgraph.checkpoint.memory import InMemorySaver

from ai_platform.analytics.__main__ import run
from ai_platform.analytics.graph import build

CASES = Path(__file__).with_name("cases.yaml")


class NoPublisher:
    def publish(self, spec: dict) -> dict:
        raise AssertionError("an evaluation never publishes")


def _problems(case: dict, state: dict) -> list[str]:
    gate = (state.get("gate") or {}).get("gate")
    if gate != "publish":
        return [f"stopped before the publish gate: {state.get('stop_reason') or gate}"]
    steps = state["plan"][1:]
    planned = {step["strategy"] for step in steps}
    queried = {metric for step in steps for metric in step["query"]["metrics"]}
    limitations = " ".join(state["insight"]["limitations"]).lower()
    out = [f"missing strategy {s}" for s in case["strategies"] if s not in planned]
    out += [f"missing metric {m}" for m in case["metrics"] if m not in queried]
    out += [f"missing limitation '{t}'" for t in case.get("limitations", []) if t not in limitations]
    return out


def evaluate(model, semantic, cases: Path = CASES) -> dict[str, list[str]]:
    workflow, graph = build(model, semantic, NoPublisher(), InMemorySaver())
    results = {}
    for case in yaml.safe_load(cases.read_text()):

        def approve(gate: dict, case=case) -> dict | None:
            if gate["gate"] == "publish" or (gate["gate"] == "clarify" and "clarify" not in case):
                return None
            comment = case["clarify"] if gate["gate"] == "clarify" else None
            return {"decision": "approve", "comment": comment, "ref": gate["ref"]}

        try:
            results[case["id"]] = _problems(case, run(graph, workflow, case["question"], approve))
        except Exception as error:
            results[case["id"]] = [f"{type(error).__name__}: {error}"]
    return results
