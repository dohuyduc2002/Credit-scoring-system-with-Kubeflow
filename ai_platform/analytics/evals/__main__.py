"""``python -m ai_platform.analytics.evals [--scripted]``: score the golden cases.

Needs SEMANTIC_MCP_URL and GATEWAY_API_KEY. Without --scripted it also needs LLM_BASE_URL and calls a real
model, which spends tokens.
"""

import sys

from ai_platform.analytics.evals.runner import evaluate
from ai_platform.analytics.evals.scripted import ScriptedModel
from ai_platform.analytics.llm import chat_model
from ai_platform.analytics.semantic import SemanticLayer
from ai_platform.analytics.settings import require


def main() -> None:
    model = ScriptedModel(rules={}, calls=[], tool_names=set()) if "--scripted" in sys.argv else chat_model()
    semantic = SemanticLayer(require("SEMANTIC_MCP_URL"), require("GATEWAY_API_KEY"))
    failures = evaluate(model, semantic)
    for case, problems in failures.items():
        print(f"{'FAIL' if problems else 'ok  '} {case} {'; '.join(problems)}")
    if any(failures.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
