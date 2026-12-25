"""Run the golden cases.

    python -m ai_platform.agents.evals llm --gateway http://localhost:8080 --prompts DIR
    python -m ai_platform.agents.evals a2a --url http://localhost:8083/agents/credit-agents/credit-coordinator

`llm` reads AGW_KEY_COORDINATOR and the three AGW_KEY_<SPECIALIST> variables. The exit code is 1 when the
score is below the threshold or a critical check failed.
"""

import argparse
import json
import sys
from pathlib import Path

from ai_platform.agents.evals.loop import Toolset
from ai_platform.agents.evals.runner import CASES, A2ATarget, LoopTarget, evaluate, summarize
from ai_platform.agents.review.a2a import A2AClient
from ai_platform.agents.settings import require

SPECIALISTS = (
    ("RISK_ANALYST", "credit"),
    ("POLICY_SPECIALIST", "credit"),
    ("MONITORING_SPECIALIST", "insights"),
)
SYSTEM_PROMPTS = ("safety.md", "coordinator.md")


def loop_target(gateway: str, prompts: Path, model: str) -> LoopTarget:
    return LoopTarget(
        system="\n".join((prompts / name).read_text() for name in SYSTEM_PROMPTS),
        llm_url=f"{gateway}/v1",
        llm_key=require("AGW_KEY_COORDINATOR"),
        model=model,
        toolsets=[Toolset(f"{gateway}/mcp/{route}", require(f"AGW_KEY_{who}")) for who, route in SPECIALISTS],
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ai_platform.agents.evals")
    commands = parser.add_subparsers(dest="target", required=True)
    llm = commands.add_parser("llm")
    llm.add_argument("--gateway", required=True)
    llm.add_argument("--prompts", type=Path, required=True)
    llm.add_argument("--model", default="credit-llm")
    a2a = commands.add_parser("a2a")
    a2a.add_argument("--url", required=True)
    for command in (llm, a2a):
        command.add_argument("--cases", type=Path, default=CASES)
        command.add_argument("--threshold", type=float, default=0.9)
    args = parser.parse_args(argv)
    if args.target == "llm":
        target = loop_target(args.gateway.rstrip("/"), args.prompts, args.model)
    else:
        target = A2ATarget(A2AClient(args.url, user="credit-evals", timeout=600))
    summary = summarize(evaluate(target, json.loads(args.cases.read_text())), args.threshold)
    print(json.dumps(summary, indent=2))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
