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
GATEWAY_DIR = ROOT / "infra/kubernetes/agent-gateway"
GATEWAY = yaml.safe_load((GATEWAY_DIR / "config.yaml").read_text().replace("${GATEWAY_PORT}", "8080"))
GATEWAY_OBJECTS = [
    doc
    for name in yaml.safe_load((GATEWAY_DIR / "kustomization.yaml").read_text())["resources"]
    for doc in yaml.safe_load_all((GATEWAY_DIR / name).read_text())
    if doc
]
GATEWAY_SERVICES = {o["metadata"]["name"] for o in GATEWAY_OBJECTS if o["kind"] == "Service"}
# RemoteMCPServer name to the MCP server it reaches through the gateway.
BEHIND = {
    "risk-analyst-tools": "credit-mcp",
    "policy-specialist-tools": "credit-mcp",
    "monitoring-specialist-tools": "insights-mcp",
}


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
    assert mcp_bindings("risk-analyst") == {"risk-analyst-tools": {"feature_lookup", "credit_scoring"}}
    assert mcp_bindings("policy-specialist") == {
        "policy-specialist-tools": {"knowledge_search", "chunk_lookup"}
    }
    assert mcp_bindings("monitoring-specialist") == {
        "monitoring-specialist-tools": {"drift_detection", "metric_lookup"}
    }
    assert mcp_bindings("credit-coordinator") == {}


def test_template_allowlists_match_the_gateway_rules_and_the_served_tools(servers):
    rules = {}
    for route in GATEWAY["binds"][0]["listeners"][0]["routes"]:
        for rule in route["policies"].get("mcpAuthorization", {}).get("rules", []):
            agent = re.search(r'apiKey\.agent == "([^"]+)"', rule)[1]
            rules[agent] = set(re.findall(r'"([a-z_]+)"', rule.split(" in ")[1]))
    offered = {name: set() for name in servers}
    for template in ("risk-analyst", "policy-specialist", "monitoring-specialist"):
        [(remote, tools)] = mcp_bindings(template).items()
        assert rules[template] == tools
        offered[BEHIND[remote]] |= tools
    for server, base_url in servers.items():
        assert offered[server] == tool_names(base_url)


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
def test_server_workload(name):
    pod = of_kind("Deployment")[name]["spec"]["template"]["spec"]
    container = pod["containers"][0]
    env = {item["name"]: item["valueFrom"]["secretKeyRef"] for item in container["env"]}
    assert env["MCP_AUTH_TOKEN"] == {"name": f"{name}-auth", "key": "token"}
    assert container["command"][-1] == f"ai_platform.agents.{name.replace('-', '_')}"
    for kind in ("ServiceAccount", "ScaledObject", "PodDisruptionBudget", "ServiceMonitor"):
        assert name in of_kind(kind), kind


def test_every_workload_is_non_root_bounded_and_probed():
    deployments = [o for o in [*OBJECTS, *GATEWAY_OBJECTS] if o["kind"] == "Deployment"]
    assert len(deployments) == 5
    for deployment in deployments:
        pod = deployment["spec"]["template"]["spec"]
        [container] = pod["containers"]
        assert pod["securityContext"]["runAsNonRoot"]
        assert container["securityContext"]["readOnlyRootFilesystem"]
        assert container["resources"]["requests"] and container["resources"]["limits"]
        assert container["readinessProbe"] and container["livenessProbe"]


def test_model_and_tools_are_reached_only_through_the_gateway():
    model = of_kind("ModelConfig")["credit-llm"]["spec"]
    origins = [model["openAI"]["baseUrl"], VALUES["providers"]["openAI"]["config"]["baseUrl"]]
    headers = {}
    for name, remote in of_kind("RemoteMCPServer").items():
        origins.append(remote["spec"]["url"])
        headers[name] = remote["spec"]["headersFrom"][0]["valueFrom"]["name"]
    hosts = [
        re.fullmatch(r"http://([a-z-]+)\.agent-gateway\.svc\.cluster\.local:8080/.*", u) for u in origins
    ]
    assert all(hosts) and {match[1] for match in hosts} <= GATEWAY_SERVICES
    # The egress gateway injects one credential per origin, so no two keys may share one.
    assert len({match[1] for match in hosts[2:]} | {hosts[0][1]}) == len(hosts[2:]) + 1
    assert headers == {name: f"gateway-key-{name.removesuffix('-tools')}" for name in BEHIND}
    assert model["apiKeySecret"] == "gateway-key-coordinator"
    policy = of_kind("NetworkPolicy")["mcp-servers"]["spec"]["ingress"][0]["from"]
    allowed = [f["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"] for f in policy]
    assert allowed == ["agent-gateway", "monitoring"]
    substrate = yaml.safe_load((ROOT / "infra/helm/kagent/substrate-values.yaml").read_text())
    assert substrate["credentialProvider"]["namespacePolicies"] == [
        {"atespace": "credit-agents", "allowedNamespaces": ["credit-agents"]}
    ]


def test_no_secret_values_are_committed():
    assert not of_kind("Secret")
    for name in ("credit-agents-env", "credit-review-env"):
        for literal in CONFIG_MAPS[name]["literals"]:
            assert not re.search(r"PASSWORD|TOKEN|KEY", literal.split("=")[0])
    gateway = (GATEWAY_DIR / "config.yaml").read_text()
    keys = re.findall(r"(?:- key|value): (\S+)", gateway)
    assert keys and all(key.startswith("${") for key in keys)
