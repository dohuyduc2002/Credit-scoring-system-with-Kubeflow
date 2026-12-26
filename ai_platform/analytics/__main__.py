"""``python -m ai_platform.analytics "question"``: one run in the terminal, state kept in memory."""

import getpass
import json
import sys
import uuid
from datetime import UTC, datetime

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from ai_platform.analytics import tracing
from ai_platform.analytics.dashboard import publisher_from_env
from ai_platform.analytics.graph import build, pending_gate
from ai_platform.analytics.llm import chat_model
from ai_platform.analytics.semantic import SemanticLayer
from ai_platform.analytics.settings import require


class LazyPublisher:
    """Metabase settings are only needed by a run that gets as far as publishing."""

    def publish(self, spec: dict) -> dict:
        return publisher_from_env().publish(spec)


def decide(gate: dict) -> dict:
    print(f"\n=== gate: {gate['gate']} ===")
    print(json.dumps(gate["content"], indent=2, default=str))
    choices = {"a": "approve", "e": "edit", "r": "reject"}
    choice = ""
    while choice not in choices:
        choice = input("[a]pprove, [e]dit, [r]eject: ").strip().lower()[:1]
    needs_text = choice == "e" or (gate["gate"] == "clarify" and choice == "a")
    comment = input("answer or comment: ").strip() if needs_text else None
    return {"decision": choices[choice], "comment": comment, "ref": gate["ref"]}


def run(graph, workflow, question: str, approve=decide) -> dict:
    """Drive a run to its end; `approve` returns a decision for a gate, or None to stop there."""
    analysis_id = str(uuid.uuid4())
    config = workflow.config(analysis_id)
    start = {"analysis_id": analysis_id, "question": question, "decisions": []}
    while True:
        with tracing.analysis(analysis_id):
            graph.invoke(start, config)
        snapshot = graph.get_state(config)
        gate = pending_gate(snapshot)
        answer = approve(gate) if gate else None
        if answer is None:
            return snapshot.values | {"gate": gate}
        stamp = {"by": getpass.getuser(), "at": datetime.now(UTC).isoformat()}
        start = Command(resume=answer | stamp)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit('usage: python -m ai_platform.analytics "question"')
    tracing.start()
    semantic = SemanticLayer(require("SEMANTIC_MCP_URL"), require("GATEWAY_API_KEY"))
    workflow, graph = build(chat_model(), semantic, LazyPublisher(), InMemorySaver())
    state = run(graph, workflow, sys.argv[1])
    print(f"\nstatus: {state['status']}")
    if state.get("stop_reason"):
        print(state["stop_reason"])
    if state.get("receipt"):
        print(state["receipt"]["url"])


if __name__ == "__main__":
    main()
