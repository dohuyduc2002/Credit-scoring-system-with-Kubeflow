"""The cluster smoke test's scripted model and pins (the cluster run itself is the cluster workflow)."""

from __future__ import annotations

import importlib.util
import json
import re

from platform_repo import ROOT, versions

CLUSTER = ROOT / "tests/cluster"

spec = importlib.util.spec_from_file_location("smoke_model", CLUSTER / "model.py")
model = importlib.util.module_from_spec(spec)
spec.loader.exec_module(model)


def tool(name: str, **properties) -> dict:
    parameters = {"type": "object", "properties": properties, "required": list(properties)}
    return {"type": "function", "function": {"name": name, "parameters": parameters}}


def test_the_scripted_model_searches_then_cites_what_came_back():
    tools = [tool("knowledge_search", query={"type": "string"}), tool("chunk_lookup")]
    content, call = model.answer({"tools": tools, "messages": [{"role": "user", "content": "hi"}]})
    assert content is None and call == ("knowledge_search", {"query": model.QUESTION})

    found = json.dumps({"results": [{"chunk_id": "policy-1#2", "title": "Affordability"}]})
    for result in (found, json.dumps({"content": [{"type": "text", "text": found}]})):
        content, call = model.answer({"tools": tools, "messages": [{"role": "tool", "content": result}]})
        assert call is None and content.startswith("CITE[policy-1#2|Affordability]")


def test_the_scripted_coordinator_delegates_then_reports_the_citation():
    tools = [tool("policy-specialist", request={"type": "string"}), tool("risk-analyst")]
    content, call = model.answer({"tools": tools, "messages": []})
    assert call == ("policy-specialist", {"request": model.QUESTION})

    reply = {"role": "tool", "content": "CITE[policy-1#2|Affordability] It does."}
    content, call = model.answer({"tools": tools, "messages": [reply]})
    report = json.loads(content)
    schema = json.loads(
        (ROOT / "infra/kubernetes/agents/prompts/decision-report.schema.json").read_text()
    )
    assert set(report) == set(schema["required"])
    assert report["status"] == "answered"
    assert report["citations"] == [{"chunk_id": "policy-1#2", "title": "Affordability"}]


def test_the_smoke_script_reads_versions_that_exist():
    script = "".join(path.read_text() for path in sorted(CLUSTER.glob("*.sh")))
    workflow = (ROOT / ".github/workflows/cluster.yaml").read_text()
    keys = set(re.findall(r"\$\(version (\w+)\)", script))
    pins = {key for group in versions().values() for key in group}
    assert keys and keys <= pins, keys
    assert all(f"make {target}" in workflow for target in ("smoke-agents", "smoke-ml", "smoke-platform"))
    assert all(re.search(r"@v\d+\.\d+\.\d+$", use) for use in re.findall(r"uses: (\S+)", workflow))
