"""A replica that dies mid-analysis: ``python crash.py <conninfo> <mcp url> <analysis id>``."""

import os
import sys

from ai_platform.analytics.evals.scripted import ScriptedModel
from ai_platform.analytics.graph import build
from ai_platform.analytics.semantic import SemanticLayer
from ai_platform.analytics.service import Service, checkpointer
from ai_platform.analytics.store import Store
from conftest import TOKEN


def main(conninfo: str, url: str, analysis_id: str) -> None:
    saver, _ = checkpointer(conninfo)
    model = ScriptedModel(rules={"planner": lambda data: os._exit(9)}, calls=[])
    workflow, graph = build(model, SemanticLayer(url, TOKEN), None, saver)
    service = Service(Store(conninfo), workflow, graph)
    with service.store.lease(analysis_id) as held:
        assert held
        service.advance(analysis_id)


if __name__ == "__main__":
    main(*sys.argv[1:])
