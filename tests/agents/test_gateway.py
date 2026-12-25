"""The released gateway binaries with the deployed configurations, real MCP servers and scripted models."""

import time

import httpx
import pytest

from ai_platform.agents.evals.scripted import ScriptedModel
from ai_platform.agents.mcp_call import call_tools
from conftest import KEYS
from mcp_client import session

CHAT = {"model": "credit-llm", "messages": [{"role": "user", "content": "policy?"}], "max_tokens": 99999}


def chat(gateway, caller="COORDINATOR", **kwargs):
    headers = {"Authorization": f"Bearer {gateway.keys[caller]}"} if caller else {}
    return httpx.post(f"{gateway.url}/v1/chat/completions", headers=headers, json=CHAT, timeout=30, **kwargs)


def tools_of(gateway, route, caller):
    listed = session(f"{gateway.url}", lambda c: c.list_tools(), KEYS[caller], f"/mcp/{route}")
    return {tool.name for tool in listed.tools}


@pytest.mark.parametrize(
    "path",
    ["/v1/chat/completions", "/analytics/v1/chat/completions", "/mcp/credit", "/mcp/insights", "/mcp/semantic"],
)
def test_every_route_rejects_callers_without_a_known_key(gateway, model, path):
    for headers in ({}, {"Authorization": "Bearer not-a-key"}):
        assert httpx.post(f"{gateway.url}{path}", headers=headers, json=CHAT).status_code == 401
    assert model.requests == []


@pytest.mark.parametrize(
    ("caller", "route", "allowed"),
    [
        ("RISK_ANALYST", "credit", {"feature_lookup", "credit_scoring"}),
        ("POLICY_SPECIALIST", "credit", {"knowledge_search", "chunk_lookup"}),
        (
            "REVIEW_SERVICE",
            "credit",
            {"feature_lookup", "credit_scoring", "knowledge_search", "chunk_lookup"},
        ),
        ("MONITORING_SPECIALIST", "insights", {"drift_detection", "metric_lookup"}),
        ("MONITORING_SPECIALIST", "credit", set()),
        ("COORDINATOR", "credit", set()),
        ("RISK_ANALYST", "insights", set()),
    ],
)
def test_each_agent_sees_only_its_tools(gateway, caller, route, allowed):
    assert tools_of(gateway, route, caller) == allowed


def test_calling_a_tool_outside_the_allow_list_is_denied(gateway, credit_api):
    with pytest.raises(Exception) as denied:
        call_tools(gateway.mcp("credit"), KEYS["POLICY_SPECIALIST"], [("credit_scoring", {"sk_id_curr": 1})])
    assert "-32602" in repr(denied.value.exceptions)
    assert credit_api.requests == []
    [score] = call_tools(gateway.mcp("credit"), KEYS["RISK_ANALYST"], [("credit_scoring", {"sk_id_curr": 1})])
    assert score["sk_id_curr"] == 1


def test_tool_results_keep_every_digit_of_a_float(gateway, credit_api):
    credit_api.amt_credit = 15.786447638603697  # re-parsed by the gateway it comes out as ...695
    lookup = [("feature_lookup", {"sk_id_curr": 1})]
    [result] = call_tools(gateway.mcp("credit"), KEYS["REVIEW_SERVICE"], lookup)
    assert result["features"]["amt_credit"] == credit_api.amt_credit


def test_model_calls_are_the_coordinators_and_capped(gateway, model):
    assert chat(gateway, "RISK_ANALYST").status_code == 403
    assert chat(gateway, "REVIEW_SERVICE").status_code == 403
    assert model.requests == []
    response = chat(gateway)
    assert response.status_code == 200, response.text
    [(path, headers, body)] = model.requests
    assert path == "/openai/v1/chat/completions"
    # Bifrost sends the limit under its current OpenAI name; the request asked for 99999.
    assert body["max_completion_tokens"] == 1024 and "max_tokens" not in body
    assert body["model"] == "credit-llm"
    assert KEYS["COORDINATOR"] not in str(headers), "the caller's key must not reach the model server"


def llm_limit(index, **values):
    def edit(config):
        route = config["binds"][0]["listeners"][0]["routes"][0]
        route["policies"]["localRateLimit"][index].update(values)

    return edit


def test_request_limit(start_gateway, model):
    gateway = start_gateway(
        llm_limit(0, maxTokens=2, tokensPerFill=2),
    )
    assert [chat(gateway).status_code for _ in range(3)] == [200, 200, 429]
    assert len(model.requests) == 2


def test_token_budget_counts_the_models_usage(start_gateway, model):
    # The scripted model reports 120 tokens a call, so the second call overdraws the budget of 200.
    gateway = start_gateway(llm_limit(1, maxTokens=200, tokensPerFill=200))
    assert [chat(gateway).status_code for _ in range(3)] == [200, 200, 429]
    assert len(model.requests) == 2


def test_tool_limit_is_per_agent(start_gateway):
    def edit(config):
        route = config["binds"][0]["listeners"][0]["routes"][1]
        route["policies"]["localRateLimit"] = [
            {
                "type": "requests",
                "maxTokens": 3,
                "tokensPerFill": 3,
                "fillInterval": "60s",
                "key": "apiKey.agent",
            }
        ]

    gateway = start_gateway(edit)

    def post(caller):
        headers = {"Authorization": f"Bearer {KEYS[caller]}", "Accept": "application/json, text/event-stream"}
        body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        response = httpx.post(gateway.mcp("credit"), headers=headers, json=body)
        return "rate limit exceeded" in response.text

    # On MCP routes the limit is a JSON-RPC error rather than HTTP 429.
    assert [post("RISK_ANALYST") for _ in range(4)] == [False, False, False, True]
    assert not post("POLICY_SPECIALIST")


def test_a_slow_model_times_out(start_gateway, model):
    def slow(messages, tools):
        time.sleep(3)
        return {"content": "late"}

    model.responder = slow
    gateway = start_gateway(LLM_TIMEOUT="1s")
    start = time.monotonic()
    assert chat(gateway).status_code == 504
    assert time.monotonic() - start < 2.5


def test_an_unavailable_model_is_retried_once(gateway, model):
    model.status = 503
    assert chat(gateway).status_code == 503
    assert len(model.requests) == 3


def test_health_based_failover_moves_to_the_second_backend(start_gateway, model):
    """The platform has one model backend. This adds a second one to show how a standby would behave."""
    dead = ScriptedModel()
    dead.status = 503

    def edit(config):
        def provider(name, host):
            return {
                "name": name,
                "provider": {"openAI": {}},
                "hostOverride": host,
                "pathPrefix": "/openai/v1",
                "policies": {
                    "health": {"unhealthyExpression": "response.code >= 500", "eviction": {"duration": "30s"}}
                },
            }

        primary = provider("primary", dead.url.removeprefix("http://"))
        config["binds"][0]["listeners"][0]["routes"][0]["backends"] = [
            {
                "ai": {
                    "groups": [
                        {"providers": [primary]},
                        {"providers": [provider("standby", "${LLM_HOST}")]},
                    ]
                }
            }
        ]

    try:
        # Past Bifrost: this is about the gateway's own failover.
        gateway = start_gateway(edit, LLM_HOST=model.url.removeprefix("http://"))
        statuses = [chat(gateway).status_code for _ in range(3)]
        assert statuses[-2:] == [200, 200], statuses
        assert len(dead.requests) <= 2 and len(model.requests) >= 2
    finally:
        dead.close()


def test_traces_and_per_agent_metrics_are_exported(gateway):
    chat(gateway)
    tools_of(gateway, "credit", "RISK_ANALYST")
    metrics = httpx.get(f"{gateway.stats_url}/metrics").text
    requests = [line for line in metrics.splitlines() if line.startswith("agentgateway_requests_total")]
    assert any('agent="credit-coordinator"' in line for line in requests), requests
    assert any('agent="risk-analyst"' in line for line in requests), requests
    assert "agentgateway_gen_ai_client_token_usage" in metrics
    deadline = time.monotonic() + 15
    while not gateway.collector.spans and time.monotonic() < deadline:
        time.sleep(0.2)
    assert gateway.collector.spans
