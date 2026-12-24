"""The servers over real HTTP: protocol, authentication, limits, errors and telemetry."""

import ast
import json
from pathlib import Path

import httpx
import pytest

from ai_platform.agents.credit_mcp import FeatureLookupResult, ScoreResult
from ai_platform.agents.db import Database
from ai_platform.agents.insights_mcp import build_server
from ai_platform.agents.server import build_app
from ai_platform.agents.settings import ConfigError, warehouse_conninfo
from conftest import SPANS, TOKEN
from mcp_client import call, error_of, session, tool_names

LIST_REQUEST = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


def test_tools_are_listed_with_typed_read_only_schemas(servers):
    listed = session(servers["credit-mcp"], lambda client: client.list_tools()).tools
    assert {tool.name for tool in listed} == {
        "feature_lookup",
        "credit_scoring",
        "knowledge_search",
        "chunk_lookup",
    }
    for tool in listed:
        assert tool.annotations.read_only_hint and tool.output_schema["type"] == "object"
    scoring = next(tool for tool in listed if tool.name == "credit_scoring")
    assert scoring.input_schema["required"] == ["sk_id_curr"]
    assert scoring.input_schema["properties"]["sk_id_curr"]["type"] == "integer"
    assert tool_names(servers["insights-mcp"]) == {"drift_detection", "metric_lookup"}


def test_plain_json_rpc_is_stateless(servers):
    response = httpx.post(
        f"{servers['credit-mcp']}/mcp",
        json=LIST_REQUEST,
        headers={**HEADERS, "Authorization": f"Bearer {TOKEN}"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert "mcp-session-id" not in response.headers
    assert len(response.json()["result"]["tools"]) == 4


@pytest.mark.parametrize("authorization", [None, "Bearer wrong-token-0123456789", TOKEN, "Basic abc"])
def test_requests_without_the_token_are_rejected(servers, credit_api, authorization):
    headers = HEADERS | ({"Authorization": authorization} if authorization else {})
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "credit_scoring", "arguments": {"sk_id_curr": 1}},
    }
    response = httpx.post(f"{servers['credit-mcp']}/mcp", json=body, headers=headers)
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert credit_api.requests == []


def test_sdk_client_with_a_wrong_token_cannot_connect(servers):
    with pytest.raises(Exception):  # noqa: B017 - the SDK wraps transport failures in groups
        session(servers["credit-mcp"], lambda client: client.list_tools(), token="x" * 20)


def test_short_server_token_is_refused():
    with pytest.raises(ConfigError):
        build_app(build_server(None), "short", lambda: None)


def test_oversized_request_is_rejected(servers):
    body = LIST_REQUEST | {"params": {"cursor": "x" * 70_000}}
    response = httpx.post(
        f"{servers['credit-mcp']}/mcp", json=body, headers={**HEADERS, "Authorization": f"Bearer {TOKEN}"}
    )
    assert response.status_code == 413


def test_probes_and_metrics_need_no_token(servers):
    base = servers["credit-mcp"]
    assert httpx.get(f"{base}/healthz").status_code == 200
    assert httpx.get(f"{base}/readyz").status_code == 200
    call(base, "credit_scoring", {"sk_id_curr": 7})
    metrics = httpx.get(f"{base}/metrics").text
    assert 'mcp_tool_calls_total{outcome="ok",server="credit-mcp",tool="credit_scoring"}' in metrics
    assert "mcp_tool_duration_seconds_bucket" in metrics


def test_readiness_fails_without_the_warehouse(run_server):
    database = Database("host=127.0.0.1 port=1 user=nobody dbname=none connect_timeout=1")
    base = run_server(build_app(build_server(database), TOKEN, database.ping))
    assert httpx.get(f"{base}/healthz").status_code == 200
    assert httpx.get(f"{base}/readyz", timeout=15).status_code == 503
    result = call(base, "metric_lookup", {"metric_name": "approval_rate"})
    assert error_of(result)["code"] == "database_unavailable"
    assert "127.0.0.1" not in result.content[0].text and "nobody" not in result.content[0].text
    database.close()


@pytest.mark.parametrize("probability", ["0.1234567890123456789", "1e-17", "0.9999999999999999", "0", "1"])
def test_score_is_passed_through_exactly(servers, credit_api, probability):
    credit_api.probability = probability
    result = call(servers["credit-mcp"], "credit_scoring", {"sk_id_curr": 100002})
    expected = float(probability)
    assert result.structured_content["probability_default"] == expected
    assert json.loads(result.content[0].text)["probability_default"] == expected
    assert result.structured_content == {
        "request_id": "7f0c",
        "sk_id_curr": 100002,
        "probability_default": expected,
        "decision": "approve",
        "model_name": "credit-underwriting",
        "model_version": "3",
    }
    method, path, headers = credit_api.requests[-1]
    assert (method, path) == ("POST", "/v1/predictions/by-id")
    assert "traceparent" in {name.lower() for name in headers}


@pytest.mark.parametrize("probability", ["1.5", "NaN", '"high"', "null"])
def test_implausible_score_is_refused_not_repaired(servers, credit_api, probability):
    credit_api.probability = probability
    result = call(servers["credit-mcp"], "credit_scoring", {"sk_id_curr": 1})
    assert error_of(result)["code"] == "upstream_error"


def test_upstream_failures_are_structured_and_leak_nothing(servers, credit_api):
    assert error_of(call(servers["credit-mcp"], "credit_scoring", {"sk_id_curr": 404404}))["code"] == (
        "not_found"
    )
    credit_api.status = 500
    for tool in ("credit_scoring", "feature_lookup"):
        result = call(servers["credit-mcp"], tool, {"sk_id_curr": 1})
        assert error_of(result)["code"] == "upstream_error"
        assert "secret" not in result.content[0].text and "db-host" not in result.content[0].text


def test_feature_lookup_withholds_protected_attributes(servers):
    result = call(servers["credit-mcp"], "feature_lookup", {"sk_id_curr": 100002}).structured_content
    assert result["features"] == {
        "amt_credit": 450000.0,
        "own_car_age": None,
        "name_contract_type": "Cash loans",
    }
    assert result["event_timestamp"] == "2025-01-05T00:00:00+00:00"
    assert result["withheld_features"] == ["code_gender", "name_family_status"]


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("credit_scoring", {"sk_id_curr": 0}),
        ("credit_scoring", {"sk_id_curr": "100002"}),
        ("credit_scoring", {}),
        ("knowledge_search", {"query": "ab"}),
        ("knowledge_search", {"query": "income", "top_k": 50}),
        ("chunk_lookup", {"chunk_id": "x'; drop table rag.document_chunks; --"}),
    ],
)
def test_invalid_arguments_never_reach_a_backend(servers, credit_api, tool, arguments):
    assert call(servers["credit-mcp"], tool, arguments).is_error
    assert credit_api.requests == []


def test_drift_returns_the_latest_window(servers):
    report = call(servers["insights-mcp"], "drift_detection", {}).structured_content
    assert report["window_end"].startswith("2025-03-01")
    assert report["model_version"] == "3" and report["drifted_count"] == 1
    assert report["features"] == [
        {"feature": "ext_source_2", "psi": 0.31, "drifted": True},
        {"feature": "amt_credit", "psi": 0.05, "drifted": False},
    ]
    missing = call(servers["insights-mcp"], "drift_detection", {"model_version": "99"})
    assert error_of(missing)["code"] == "not_found"


def test_metric_lookup_filters_truncates_and_names_known_metrics(servers):
    base = servers["insights-mcp"]
    result = call(base, "metric_lookup", {"metric_name": "approval_rate", "limit": 2}).structured_content
    assert [point["metric_value"] for point in result["points"]] == [0.69, 0.73]
    assert result["truncated"]
    ranged = call(
        base, "metric_lookup", {"metric_name": "approval_rate", "end_date": "2025-01-01"}
    ).structured_content
    assert [point["metric_date"] for point in ranged["points"]] == ["2025-01-01"]
    unknown = error_of(call(base, "metric_lookup", {"metric_name": "nope"}))
    assert unknown["code"] == "not_found" and "approval_rate" in unknown["message"]


def test_tool_calls_are_traced(servers):
    SPANS.clear()
    call(servers["credit-mcp"], "credit_scoring", {"sk_id_curr": 5})
    spans = {span.name: span for span in SPANS.get_finished_spans()}
    tool, upstream = spans["tools/call credit_scoring"], spans["credit_api.request"]
    assert upstream.context.trace_id == tool.context.trace_id


def test_warehouse_conninfo_is_read_only_with_a_timeout(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_HOST", "h")
    monkeypatch.setenv("WAREHOUSE_USER", "u")
    conninfo = warehouse_conninfo(read_only=True)
    assert "default_transaction_read_only=on" in conninfo and "statement_timeout=5000" in conninfo
    assert "read_only" not in warehouse_conninfo(read_only=False)


def test_result_models_match_the_credit_api_schemas():
    """The fake above is only as good as its shape, so compare field names with the API's own models."""
    path = Path(__file__).resolve().parents[2] / "ai_platform/inference/schemas.py"
    fields = {
        node.name: {item.target.id for item in node.body if isinstance(item, ast.AnnAssign)}
        for node in ast.parse(path.read_text()).body
        if isinstance(node, ast.ClassDef)
    }
    assert set(ScoreResult.model_fields) == fields["Prediction"]
    assert set(FeatureLookupResult.model_fields) == fields["FeatureResponse"] | {"withheld_features"}
    assert fields["PredictionResponse"] == {"predictions"}
