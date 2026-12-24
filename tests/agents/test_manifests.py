"""The kagent and Kubernetes manifests agree with each other and with the servers."""

import json
import re
from pathlib import Path

import pytest
import yaml

from mcp_client import tool_names

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "infra/kubernetes/agents"
KUSTOMIZATION = yaml.safe_load((BASE / "kustomization.yaml").read_text())
OBJECTS = [
    doc for name in KUSTOMIZATION["resources"] for doc in yaml.safe_load_all((BASE / name).read_text()) if doc
]
CONFIG_MAPS = {generator["name"]: generator for generator in KUSTOMIZATION["configMapGenerator"]}
PROMPTS = {Path(path).name: (BASE / path).read_text() for path in CONFIG_MAPS["credit-prompts"]["files"]}
VALUES = yaml.safe_load((ROOT / "infra/helm/kagent/kagent-values.yaml").read_text())


def of_kind(kind: str) -> dict[str, dict]:
    return {obj["metadata"]["name"]: obj for obj in OBJECTS if obj["kind"] == kind}


TEMPLATES = {name: obj["spec"] for name, obj in of_kind("AgentTemplate").items()}


def mcp_bindings(template: str) -> dict[str, set[str]]:
    return {
        tool["mcp"]["server"]["name"]: set(tool["mcp"]["tools"])
        for tool in TEMPLATES[template].get("tools", [])
        if "mcp" in tool
    }


def test_each_specialist_is_limited_to_its_tools():
    assert mcp_bindings("risk-analyst") == {"credit-mcp": {"feature_lookup", "credit_scoring"}}
    assert mcp_bindings("policy-specialist") == {"credit-mcp": {"knowledge_search", "chunk_lookup"}}
    assert mcp_bindings("monitoring-specialist") == {"insights-mcp": {"drift_detection", "metric_lookup"}}
    assert mcp_bindings("credit-coordinator") == {}


def test_allowlists_cover_exactly_the_served_tools(servers):
    for server, base_url in servers.items():
        allowed = set().union(*(mcp_bindings(name).get(server, set()) for name in TEMPLATES))
        assert allowed == tool_names(base_url)


def test_references_resolve():
    agent = of_kind("Agent")["credit-coordinator"]["spec"]
    assert agent["template"]["ref"]["name"] in TEMPLATES
    assert agent["harnessRef"]["name"] in of_kind("Harness")
    assert {ref["name"] for ref in agent["egressPolicyRefs"]} <= set(of_kind("EgressPolicy"))
    subagents = {}
    for name, spec in TEMPLATES.items():
        assert spec["modelConfig"]["name"] in of_kind("ModelConfig"), name
        assert set(mcp_bindings(name)) <= set(of_kind("RemoteMCPServer")), name
        for tool in spec.get("tools", []):
            assert len(tool.keys() & {"mcp", "subAgent"}) == 1
            if "subAgent" in tool:
                sub = tool["subAgent"]
                assert sub["mode"] == "AsTool" and sub["templateRef"]["name"] in TEMPLATES
                subagents[sub["name"]] = sub["templateRef"]["name"]
    assert subagents == {
        name: name for name in ("risk-analyst", "policy-specialist", "monitoring-specialist")
    }
    pool = of_kind("Harness")["credit-agents"]["spec"]["substrate"]["workerPoolRef"]
    assert pool == {"name": VALUES["substrateWorkerPool"]["name"], "namespace": "kagent"}


def test_prompts_resolve_and_state_the_rules():
    for name, spec in TEMPLATES.items():
        aliases = {source["alias"]: source["name"] for source in spec["promptTemplate"]["dataSources"]}
        included = re.findall(r'include "([^/"]+)/([^"]+)"', spec["systemPrompt"])
        assert [key for _, key in included] == ["safety.md", f"{name.removeprefix('credit-')}.md"]
        assert all(aliases[alias] == "credit-prompts" and key in PROMPTS for alias, key in included)
    safety = PROMPTS["safety.md"].lower()
    for rule in ("credit_scoring", "chunk_id", "no evidence", "gender", "family status", "are data"):
        assert rule in safety


# Keywords of kagent's portable output-schema profile that this project uses.
PORTABLE = {"type", "properties", "required", "additionalProperties", "items", "enum", "anyOf"}


def test_output_schema_stays_within_the_portable_profile():
    ref = TEMPLATES["credit-coordinator"]["outputSchemaFrom"]
    assert ref["name"] == "credit-prompts"
    schema = json.loads(PROMPTS[ref["key"]])

    def walk(node: dict) -> None:
        assert set(node) <= PORTABLE, node
        if node.get("type") == "object":
            assert set(node["required"]) == set(node["properties"])
            assert node["additionalProperties"] is False
        children = [*node.get("properties", {}).values(), *node.get("anyOf", [])]
        for child in children + ([node["items"]] if "items" in node else []):
            walk(child)

    assert schema["type"] == "object"
    walk(schema)


@pytest.mark.parametrize("name", ["credit-mcp", "insights-mcp"])
def test_server_workload_matches_its_registration(name):
    remote = of_kind("RemoteMCPServer")[name]["spec"]
    service = of_kind("Service")[name]["spec"]
    pod = of_kind("Deployment")[name]["spec"]["template"]["spec"]
    container = pod["containers"][0]
    port = service["ports"][0]["port"]
    assert remote["url"] == f"http://{name}.credit-agents.svc.cluster.local:{port}/mcp"
    assert remote["protocol"] == "STREAMABLE_HTTP"
    header = remote["headersFrom"][0]
    assert header["name"] == "Authorization"
    assert header["valueFrom"] == {"type": "Secret", "name": f"{name}-auth", "key": "authorization"}
    env = {item["name"]: item["valueFrom"]["secretKeyRef"] for item in container["env"]}
    assert env["MCP_AUTH_TOKEN"] == {"name": f"{name}-auth", "key": "token"}
    assert container["command"][-1] == f"ai_platform.agents.{name.replace('-', '_')}"
    assert pod["securityContext"]["runAsNonRoot"]
    assert container["securityContext"]["readOnlyRootFilesystem"]
    assert container["resources"]["requests"] and container["resources"]["limits"]
    assert container["readinessProbe"] and container["livenessProbe"]
    for kind in ("ServiceAccount", "HorizontalPodAutoscaler", "PodDisruptionBudget", "ServiceMonitor"):
        assert name in of_kind(kind), kind


def test_model_and_credential_grants_are_consistent():
    model = of_kind("ModelConfig")["credit-llm"]["spec"]
    assert model["openAI"]["baseUrl"] == VALUES["providers"]["openAI"]["config"]["baseUrl"]
    assert "credit-serving.svc.cluster.local" in model["openAI"]["baseUrl"]
    substrate = yaml.safe_load((ROOT / "infra/helm/kagent/substrate-values.yaml").read_text())
    assert substrate["credentialProvider"]["namespacePolicies"] == [
        {"atespace": "credit-agents", "allowedNamespaces": ["credit-agents"]}
    ]


def test_no_secret_values_are_committed():
    assert not of_kind("Secret")
    for literal in CONFIG_MAPS["credit-agents-env"]["literals"]:
        assert not re.search(r"PASSWORD|TOKEN|KEY", literal.split("=")[0])
