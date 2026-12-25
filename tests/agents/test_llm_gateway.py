"""The whole model chain on the released binaries: caller -> agentgateway -> Bifrost -> self-hosted or
external, both models scripted. Who may call is agentgateway's decision, which model answers is Bifrost's."""

import json
import re
import time

import httpx
import pytest

from conftest import KEYS
from llm_gateway import ADMIN, EXTERNAL_MODEL, VIRTUAL_KEYS
from mcp_client import session

SECRET_QUESTION = "what is the default rate of the marmalade segment?"
MESSAGES = [{"role": "user", "content": SECRET_QUESTION}]
ROUTES = {"review": "/v1/chat/completions", "analytics": "/analytics/v1/chat/completions"}
CALLER = {"review": "COORDINATOR", "analytics": "ANALYTICS_AGENT"}
SEMANTIC_TOOLS = {"list_metrics", "query_metric", "metric_lineage", "search_context"}


def ask(gateway, route, caller=None, headers=None, **body):
    key = gateway.keys[caller or CALLER[route]]
    return httpx.post(
        gateway.url + ROUTES[route],
        headers={"Authorization": f"Bearer {key}", **(headers or {})},
        json={"model": "credit-llm", "messages": MESSAGES, **body},
        timeout=60,
    )


def received(scripted) -> list[tuple[str, dict, dict]]:
    return [(path, {k.lower(): v for k, v in headers.items()}, body) for path, headers, body in scripted.requests]


def test_analytics_goes_to_the_external_api_with_its_key_and_model(gateway, model):
    response = ask(gateway, "analytics", model="gpt-of-my-choice", max_completion_tokens=99999)
    assert response.status_code == 200, response.text
    [(path, headers, body)] = received(gateway.external)
    assert path == "/v1/chat/completions"
    assert body["model"] == EXTERNAL_MODEL
    assert body["max_completion_tokens"] == 4096
    assert headers["authorization"] == "Bearer external-api-key"
    assert KEYS["ANALYTICS_AGENT"] not in str(headers) and VIRTUAL_KEYS["BIFROST_KEY_ANALYTICS"] not in str(headers)
    assert model.requests == []


def test_typed_output_and_tools_pass_both_gateways(gateway):
    schema = {"name": "plan", "strict": True, "schema": {"type": "object", "properties": {}}}
    tools = [{"type": "function", "function": {"name": "plan", "parameters": {"type": "object"}}}]
    response = ask(
        gateway, "analytics", response_format={"type": "json_schema", "json_schema": schema}, tools=tools
    )
    assert response.status_code == 200, response.text
    [(_, _, body)] = received(gateway.external)
    assert body["response_format"]["json_schema"]["name"] == "plan"
    assert [tool["function"]["name"] for tool in body["tools"]] == ["plan"]


@pytest.mark.parametrize("status", [401, 429, 500, 503])
def test_analytics_falls_back_to_the_self_hosted_model(gateway, model, status):
    gateway.external.status = status
    response = ask(gateway, "analytics")
    assert response.status_code == 200, response.text
    assert gateway.external.requests
    [(path, _, body)] = received(model)
    assert (path, body["model"]) == ("/openai/v1/chat/completions", "credit-llm")
    assert body["max_completion_tokens"] == 4096
    # What the fallback alert counts (infra/kubernetes/observability/prometheus-rules.yaml).
    metrics = httpx.get(f"{gateway.bifrost_url}/metrics").text
    assert re.search(r'bifrost_success_requests_total\{[^}]*fallback_index="1"[^}]*virtual_key_name="analytics"', metrics)
    assert re.search(r'bifrost_error_requests_total\{[^}]*provider="external"', metrics)


def test_analytics_falls_back_when_the_external_api_hangs(start_gateway, model):
    def edit(config):
        network = config["providers"]["external"]["network_config"]
        network.update(default_request_timeout_in_seconds=1, max_retries=0)

    gateway = start_gateway(bifrost={"edit": edit})

    def slow(messages, tools):
        time.sleep(5)
        return {"content": "late"}

    gateway.external.responder = slow
    assert ask(gateway, "analytics").status_code == 200
    assert len(model.requests) == 1


@pytest.mark.parametrize("key", [None, ""], ids=["unset", "empty"])
def test_without_an_external_key_the_gateway_starts_and_analytics_stays_self_hosted(
    start_gateway, model, key
):
    gateway = start_gateway(bifrost={"EXTERNAL_LLM_API_KEY": key})
    response = ask(gateway, "analytics")
    assert response.status_code == 200, response.text
    assert gateway.external.requests == []
    assert [body["model"] for _, _, body in model.requests] == ["credit-llm"]
    # The external-API alert leaves this setup alone.
    metrics = httpx.get(f"{gateway.bifrost_url}/metrics").text
    errors = re.findall(r'bifrost_error_requests_total\{[^}]*provider="external"[^}]*\}', metrics)
    assert errors and all('error_type="caller_model_not_available"' in line for line in errors)


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"model": "analytics"},
        {"model": "external/analytics"},
        {"model": EXTERNAL_MODEL, "fallbacks": ["external/analytics"]},
    ],
    ids=["plain", "analytics", "external", "fallbacks"],
)
@pytest.mark.parametrize("down", [False, True], ids=["model up", "model down"])
def test_review_traffic_never_reaches_the_external_api(gateway, model, extra, down):
    if down:
        model.status = 503
    response = ask(gateway, "review", headers={"x-model-provider": "external"}, **extra)
    assert response.status_code == (503 if down else 200), response.text
    assert gateway.external.requests == []
    assert model.requests and {body["model"] for _, _, body in model.requests} == {"credit-llm"}


@pytest.mark.parametrize("header", ["x-bf-vk", "x-api-key", "x-goog-api-key", "x-bf-passthrough-extra-params"])
@pytest.mark.parametrize("route", ["review", "analytics"])
def test_a_caller_cannot_bring_its_own_virtual_key(gateway, model, route, header):
    """Bifrost would let these outrank the key agentgateway adds, even a valid key of the other class."""
    stolen = VIRTUAL_KEYS["BIFROST_KEY_ANALYTICS" if route == "review" else "BIFROST_KEY_REVIEW"]
    response = ask(gateway, route, headers={header: stolen}, model="analytics")
    assert response.status_code == 403, response.text
    assert model.requests == [] and gateway.external.requests == []


def test_each_caller_has_one_model_route(gateway, model):
    assert ask(gateway, "review", "ANALYTICS_AGENT").status_code == 403
    for caller in ("COORDINATOR", "RISK_ANALYST", "REVIEW_SERVICE"):
        assert ask(gateway, "analytics", caller).status_code == 403
    assert model.requests == [] and gateway.external.requests == []
    for path in ("/v1/completions", "/v1/responses", "/analytics/v1/models"):
        headers = {"Authorization": f"Bearer {KEYS['COORDINATOR']}"}
        assert httpx.post(gateway.url + path, headers=headers, json={}).status_code == 404, path


def test_semantic_and_credit_tools_do_not_cross(gateway):
    def tools(route, caller):
        listed = session(gateway.url, lambda c: c.list_tools(), KEYS[caller], f"/mcp/{route}")
        return {tool.name for tool in listed.tools}

    assert tools("semantic", "ANALYTICS_AGENT") == SEMANTIC_TOOLS
    assert tools("credit", "ANALYTICS_AGENT") == set()
    assert tools("insights", "ANALYTICS_AGENT") == set()
    for caller in ("COORDINATOR", "RISK_ANALYST", "REVIEW_SERVICE", "MONITORING_SPECIALIST"):
        assert tools("semantic", caller) == set(), caller
    for name in ("query_metric", "search_context"):
        with pytest.raises(Exception) as denied:
            session(
                gateway.url,
                lambda c, name=name: c.call_tool(name, {}),
                KEYS["REVIEW_SERVICE"],
                "/mcp/semantic",
            )
        assert "-32602" in repr(denied.value.exceptions)


def test_bifrost_itself_refuses_what_agentgateway_never_sends(gateway, model):
    def post(key, name):
        headers = {"Authorization": f"Bearer {key}"} if key else {}
        body = {"model": name, "messages": MESSAGES}
        return httpx.post(f"{gateway.bifrost_url}/v1/chat/completions", headers=headers, json=body)

    review = VIRTUAL_KEYS["BIFROST_KEY_REVIEW"]
    assert post(None, "credit-llm").status_code == 401
    assert post("sk-bf-unknown-000000000000", "credit-llm").status_code in (401, 403)
    assert post("external-api-key", "credit-llm").status_code in (401, 403)
    assert post(review, f"external/{EXTERNAL_MODEL}").status_code == 403
    assert gateway.external.requests == [] and model.requests == []
    # The admin API needs the password; Prometheus scrapes without one.
    assert httpx.get(f"{gateway.bifrost_url}/api/providers").status_code == 401
    assert httpx.get(f"{gateway.bifrost_url}/api/providers", auth=ADMIN).status_code == 200
    assert httpx.get(f"{gateway.bifrost_url}/metrics").status_code == 200


def test_prompts_are_not_logged(gateway, tmp_path):
    assert ask(gateway, "analytics").status_code == 200
    assert ask(gateway, "review").status_code == 200
    time.sleep(0.5)
    logs = [path.read_text() for path in tmp_path.glob("**/*.log")]
    assert len(logs) >= 2 and not any("marmalade" in log for log in logs)
    stored = b"".join(path.read_bytes() for path in tmp_path.glob("bifrost-*/*.db*"))
    assert stored and b"marmalade" not in stored


def test_the_deployed_configuration_keeps_secrets_in_the_environment():
    from llm_gateway import CONFIG_DIR

    config = json.loads((CONFIG_DIR / "config.json").read_text())
    values = [config["encryption_key"], *config["governance"]["auth_config"].values()]
    values += [vk["value"] for vk in config["governance"]["virtual_keys"]]
    values += [key["value"] for p in config["providers"].values() for key in p["keys"] if key["value"]]
    assert all(value is True or value.startswith("env.") for value in values), values


def test_only_the_self_hosted_model_may_have_a_private_address():
    """Bifrost refuses private addresses unless told otherwise, and in the cluster the model has one.
    It exempts loopback, so the tests above cannot notice."""
    from llm_gateway import CONFIG_DIR

    providers = json.loads((CONFIG_DIR / "config.json").read_text())["providers"]
    allowed = {name for name, p in providers.items() if p["network_config"].get("allow_private_network")}
    assert allowed == {"vllm"}
