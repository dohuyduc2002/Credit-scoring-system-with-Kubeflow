"""One analysis traced as the service traces it, in its own process: tracing patches LangChain for good.

``python traced_run.py <mcp url>`` approves up to the publish gate and prints one line of JSON. With
TRACED_RUN_ERROR set, the planner's model call fails with that message.
"""

import json
import os
import sys
import time

from langgraph.checkpoint.memory import InMemorySaver

from ai_platform.analytics import tracing
from ai_platform.analytics.__main__ import run
from ai_platform.analytics.evals.scripted import ScriptedModel
from ai_platform.analytics.graph import build
from ai_platform.analytics.semantic import SemanticLayer
from conftest import TOKEN, FakePublisher

QUESTION = "Why did the default rate change last month?"


def approve(gate: dict) -> dict | None:
    if gate["gate"] == "publish":
        return None
    return {"decision": "approve", "comment": None, "ref": gate["ref"]}


def fail(data: dict) -> dict:
    raise RuntimeError(os.environ["TRACED_RUN_ERROR"])


def main(url: str) -> None:
    began = time.monotonic()
    tracing.start()
    startup = time.monotonic() - began
    rules = {"planner": fail} if "TRACED_RUN_ERROR" in os.environ else {}
    model = ScriptedModel(rules=rules, calls=[], tool_names=set())
    workflow, graph = build(model, SemanticLayer(url, TOKEN), FakePublisher(), InMemorySaver())
    began = time.monotonic()
    try:
        state = run(graph, workflow, QUESTION, approve)
        out = {"analysis_id": state["analysis_id"], "gate": state["gate"]["gate"]}
    except RuntimeError as error:
        out = {"error": str(error)}
    out |= {"startup": startup, "seconds": time.monotonic() - began}
    print(json.dumps(out | {"mlflow_imported": "mlflow" in sys.modules}), flush=True)


if __name__ == "__main__":
    main(sys.argv[1])
