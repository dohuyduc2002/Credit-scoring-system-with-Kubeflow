"""Opt-in check against a real model: ``python -m ai_platform.analytics.smoke ["question"]``.

It spends tokens, so nothing runs it automatically. One question goes through every stage up to the publish
gate; nothing is published. Needs LLM_BASE_URL, GATEWAY_API_KEY and SEMANTIC_MCP_URL.
"""

import json
import sys

from langgraph.checkpoint.memory import InMemorySaver

from ai_platform.analytics import tracing
from ai_platform.analytics.__main__ import LazyPublisher, run
from ai_platform.analytics.graph import build
from ai_platform.analytics.llm import chat_model
from ai_platform.analytics.semantic import SemanticLayer
from ai_platform.analytics.settings import ConfigError, require
from ai_platform.analytics.telemetry import MODEL_CALLS, MODEL_TOKENS

QUESTION = "Which contract types account for the change in application volume last month?"


def approve(gate: dict) -> dict | None:
    """Pass the plan and insight gates so that every role is exercised; stop before publishing."""
    if gate["gate"] not in ("plan", "insight"):
        return None
    print(f"gate {gate['gate']}: approved by the smoke run")
    return {"decision": "approve", "comment": None, "ref": gate["ref"]}


def usage() -> dict:
    out: dict = {}
    for metric, key in ((MODEL_CALLS, None), (MODEL_TOKENS, "kind")):
        for sample in metric.collect()[0].samples:
            if sample.name.endswith("_total"):
                out.setdefault(sample.labels["role"], {})[sample.labels.get(key, "calls")] = int(sample.value)
    return out


def main(model=None, semantic=None) -> None:
    try:
        model = model or (require("LLM_BASE_URL") and require("GATEWAY_API_KEY") and chat_model())
        semantic = semantic or SemanticLayer(require("SEMANTIC_MCP_URL"), require("GATEWAY_API_KEY"))
    except ConfigError as error:
        raise SystemExit(f"smoke test not run: {error}") from None
    tracing.start()
    workflow, graph = build(model, semantic, LazyPublisher(), InMemorySaver())
    state = run(graph, workflow, sys.argv[1] if len(sys.argv) > 1 else QUESTION, approve)
    gate = state.get("gate")
    print(json.dumps({"reached": gate["gate"] if gate else state.get("status"), "usage": usage()}, indent=2))
    if not gate or gate["gate"] != "publish":
        raise SystemExit(state.get("stop_reason") or "the run did not reach the publish gate")


if __name__ == "__main__":
    main()
