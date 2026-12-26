"""The servers over real HTTP: protocol, authentication, limits, errors and telemetry."""

import ast
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from ai_platform.agents.credit_mcp import ScoreResult
from ai_platform.agents.db import Database
from ai_platform.agents.insights_mcp import build_server
from ai_platform.agents.server import build_app
from ai_platform.agents.settings import ConfigError, app_db_conninfo
from ai_platform.ml.contract import load_contract
from conftest import SPANS, TOKEN
from mcp_client import call, error_of, session, tool_names

ROOT = Path(__file__).resolve().parents[2]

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
def test_requests_without_the_token_are_rejected(servers, serving, authorization):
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
    assert serving.requests == []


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


def test_readiness_fails_without_the_database(run_server):
    database = Database("host=127.0.0.1 port=1 user=nobody dbname=none connect_timeout=1")
    base = run_server(build_app(build_server(database), TOKEN, database.ping))
    assert httpx.get(f"{base}/healthz").status_code == 200
    assert httpx.get(f"{base}/readyz", timeout=15).status_code == 503
    result = call(base, "metric_lookup", {"metric_name": "approval_rate"})
    assert error_of(result)["code"] == "database_unavailable"
    assert "127.0.0.1" not in result.content[0].text and "nobody" not in result.content[0].text
    database.close()


@pytest.mark.parametrize("probability", ["0.1234567890123456789", "1e-17", "0.9999999999999999", "0", "1"])
def test_score_is_passed_through_exactly(servers, serving, probability):
    serving.probability = probability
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
    method, path, headers = serving.requests[-1]
    assert (method, path) == ("POST", "/v1/models/credit-scorer:predict")
    assert "traceparent" in {name.lower() for name in headers}


@pytest.mark.parametrize("probability", ["1.5", "NaN", '"high"', "null"])
def test_implausible_score_is_refused_not_repaired(servers, serving, probability):
    serving.probability = probability
    result = call(servers["credit-mcp"], "credit_scoring", {"sk_id_curr": 1})
    assert error_of(result)["code"] == "upstream_error"


def test_upstream_failures_are_structured_and_leak_nothing(servers, serving):
    for tool in ("credit_scoring", "feature_lookup"):
        unknown = call(servers["credit-mcp"], tool, {"sk_id_curr": 404404})
        assert error_of(unknown)["code"] == "not_found"
    serving.status = 500
    for tool in ("credit_scoring", "feature_lookup"):
        result = call(servers["credit-mcp"], tool, {"sk_id_curr": 1})
        assert error_of(result)["code"] == "upstream_error"
        assert "secret" not in result.content[0].text and "db-host" not in result.content[0].text


def test_feature_lookup_withholds_protected_attributes(servers):
    result = call(servers["credit-mcp"], "feature_lookup", {"sk_id_curr": 100002}).structured_content
    features = result["features"]
    contract = load_contract()
    assert set(features) == set(contract.features) - {"code_gender", "name_family_status"}
    assert (features["amt_credit"], features["own_car_age"]) == (450000.0, None)
    assert features["name_contract_type"] == "Cash loans"
    # No earlier loans are online: counts are zero and ratios unknown, as in the gold table.
    assert (features["prev_application_count"], features["prev_approved_rate"]) == (0.0, None)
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
def test_invalid_arguments_never_reach_a_backend(servers, serving, tool, arguments):
    assert call(servers["credit-mcp"], tool, arguments).is_error
    assert serving.requests == []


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
    tool, upstream = spans["tools/call credit_scoring"], spans["scorer.request"]
    assert upstream.context.trace_id == tool.context.trace_id


def test_app_db_conninfo_is_read_only_with_a_timeout(monkeypatch):
    monkeypatch.setenv("APP_DB_HOST", "h")
    monkeypatch.setenv("APP_DB_USER", "u")
    conninfo = app_db_conninfo(read_only=True)
    assert "default_transaction_read_only=on" in conninfo and "statement_timeout=5000" in conninfo
    assert "read_only" not in app_db_conninfo(read_only=False)


def test_the_score_model_matches_what_the_transformer_answers():
    """The fake above is only as good as its shape, so compare with the transformer's own item type."""
    tree = ast.parse((ROOT / "ai_platform/serving/transformer.py").read_text())
    [prediction] = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Prediction"]
    fields = {item.target.id for item in prediction.body if isinstance(item, ast.AnnAssign)}
    assert set(ScoreResult.model_fields) == fields


def test_the_image_holds_what_its_processes_import(tmp_path):
    text = (ROOT / "ai_platform/agents/Dockerfile").read_text()
    for sources, target in re.findall(r"^COPY (?!--from)(\S.*) /app/(\S+)$", text, re.MULTILINE):
        for source in sources.split():
            if (ROOT / source).is_dir():
                ignore = shutil.ignore_patterns("__pycache__", ".*")
                shutil.copytree(ROOT / source, tmp_path / target, ignore=ignore, dirs_exist_ok=True)
            else:
                (tmp_path / target).mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / source, tmp_path / target)
    modules = "credit_mcp, insights_mcp, review.api, review.worker"
    subprocess.run(
        [sys.executable, "-c", "; ".join(f"import ai_platform.agents.{m}" for m in modules.split(", "))],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(tmp_path)},
        check=True,
    )
