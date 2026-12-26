"""The built Bifrost with the token-cap plugin, in front of a fake OpenAI-compatible upstream.

Every assertion about the cap is made on what the upstream received. Build the image from
infra/docker/bifrost.Dockerfile, copy /app/main and /app/plugins/tokencap.so out of it, then:

    BIFROST_BIN=.../main BIFROST_TOKENCAP_SO=.../tokencap.so pytest tests/llm_gateway
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import threading
import time
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

BINARY = os.environ.get("BIFROST_BIN")
PLUGIN = os.environ.get("BIFROST_TOKENCAP_SO")
pytestmark = pytest.mark.skipif(
    not (BINARY and PLUGIN),
    reason="set BIFROST_BIN and BIFROST_TOKENCAP_SO to what infra/docker/bifrost.Dockerfile builds",
)

# The default differs from every listed cap, so a key that is not recognised shows.
DEFAULT, REVIEW, ANALYTICS = 512, 1024, 4096
CAPS = {"review": REVIEW, "analytics": ANALYTICS, "unlisted": DEFAULT}
KEYS = {name: f"sk-bf-{name}-0123456789abcdef" for name in CAPS}
PROVIDERS = ["vllm", "external"]
# The self-hosted key serves one model; each provider has its own wire converter.
MODELS = {"vllm": "vllm/credit-llm", "external": "external/fake-model"}
PLUGIN_CONFIG = {"default_max_output_tokens": DEFAULT, "virtual_keys": {"review": REVIEW, "analytics": ANALYTICS}}
MESSAGES = [{"role": "user", "content": "policy?"}]
# Whatever an OpenAI-compatible or vLLM server reads to decide how much to generate.
LIMITS = ("max_tokens", "max_completion_tokens", "max_output_tokens")


class Upstream(BaseHTTPRequestHandler):
    """Records each model call. The model "failing" answers 503, so that fallbacks run."""

    calls: list[tuple[str, dict, dict]] = []

    def log_message(self, *_):
        pass

    def reply(self, status: int, body: str, kind: str = "application/json"):
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body.encode())

    def do_GET(self):
        self.reply(200, json.dumps({"object": "list", "data": []}))

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        type(self).calls.append((self.path, {k.lower(): v for k, v in self.headers.items()}, body))
        if body["model"] == "failing":
            return self.reply(503, json.dumps({"error": {"message": "unavailable"}}))
        model = body["model"]
        usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        if self.path.endswith("/responses"):
            done = {"id": "resp-1", "object": "response", "created_at": 0, "model": model, "status": "completed",
                    "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}  # fmt: skip
            if not body.get("stream"):
                return self.reply(200, json.dumps(done))
            event = {"type": "response.completed", "sequence_number": 0, "response": done}
            return self.reply(200, f"event: response.completed\ndata: {json.dumps(event)}\n\n", "text/event-stream")
        chat = self.path.endswith("/chat/completions")
        base = {"id": "cmpl-1", "created": 0, "model": model}
        base["object"] = "chat.completion" if chat else "text_completion"
        if body.get("stream"):
            choice = {"index": 0, "finish_reason": "stop"}
            choice.update({"delta": {"content": "ok"}} if chat else {"text": "ok"})
            chunk = base | {"choices": [choice], "usage": usage}
            if chat:
                chunk["object"] = "chat.completion.chunk"
            return self.reply(200, f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n", "text/event-stream")
        choice = {"index": 0, "finish_reason": "stop"}
        choice.update({"message": {"role": "assistant", "content": "ok"}} if chat else {"text": "ok"})
        self.reply(200, json.dumps(base | {"choices": [choice], "usage": usage}))


@pytest.fixture(scope="module")
def upstream():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


def configuration(upstream: str, plugin: dict | None) -> dict:
    """The deployment's shape (infra/kubernetes/llm-gateway/config.json) with test keys."""
    every = [{"provider": p, "weight": 1, "allowed_models": ["*"], "key_ids": ["*"]} for p in PROVIDERS]
    network = {"allow_private_network": True, "max_retries": 0}
    pricing = {name: "file://./empty.json" for name in ("pricing_url", "model_parameters_url", "mcp_library_url")}
    config = {
        "version": 2,
        "source_of_truth": "config.json",
        "client": {"enforce_auth_on_inference": True, "allow_direct_keys": False, "enable_logging": False,
                   "disable_content_logging": True, "whitelisted_routes": ["/metrics"]},  # fmt: skip
        "config_store": {"enabled": True, "type": "sqlite", "config": {"path": "config.db"}},
        # On, unlike the deployment, so that the async routes exist and are shown to be closed.
        "logs_store": {"enabled": True, "type": "sqlite", "config": {"path": "logs.db"}},
        "providers": {
            "vllm": {
                "keys": [{"name": "self-hosted", "value": "", "weight": 1, "models": ["*"],
                          "vllm_key_config": {"url": f"{upstream}/self", "model_name": "credit-llm"}}],  # fmt: skip
                "network_config": network,
            },
            "external": {
                "keys": [{"name": "external", "value": "fake-upstream-key", "weight": 1, "models": ["*"]}],
                "network_config": network | {"base_url": f"{upstream}/external"},
                "custom_provider_config": {"base_provider_type": "openai"},
            },
        },
        "governance": {
            "virtual_keys": [
                {"id": name, "name": name, "value": value, "provider_configs": every}
                for name, value in KEYS.items()
            ],
            "routing_rules": [
                {"id": "routed", "name": "routed", "cel_expression": 'model == "routed"',
                 "targets": [{"provider": "external", "model": "failing", "weight": 1}],
                 "fallbacks": ["vllm/credit-llm"], "scope": "virtual_key", "scope_id": "analytics",
                 "priority": 0}  # fmt: skip
            ],
        },
        "framework": {"pricing": pricing | {"mcp_library_sync_interval": 0, "live_models_sync_interval": 0}},
    }
    if plugin is not None:
        config["plugins"] = [{"enabled": True, "name": "tokencap"} | plugin]
    return config


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def bifrost(directory: Path, config: dict):
    """Run the built binary; yields (process, port, log file) without waiting for it."""
    (directory / "config.json").write_text(json.dumps(config))
    (directory / "empty.json").write_text("{}")
    port, log = free_port(), directory / "bifrost.log"
    with log.open("w") as output:
        process = subprocess.Popen(
            [BINARY, "-app-dir", str(directory), "-host", "127.0.0.1", "-port", str(port)],
            cwd=directory, env={"PATH": os.environ["PATH"]}, stdout=output, stderr=subprocess.STDOUT,  # fmt: skip
        )
    try:
        yield process, port, log
    finally:
        process.terminate()
        process.wait(timeout=30)


def wait_healthy(process, port: int, log: Path) -> int:
    deadline = time.monotonic() + 60
    while True:
        assert process.poll() is None and time.monotonic() < deadline, log.read_text()[-4000:]
        try:
            if request(port, "GET", "/health", key=None)[0] == 200:
                return port
        except OSError:
            pass
        time.sleep(0.05)


@pytest.fixture(scope="module")
def gateway(tmp_path_factory, upstream):
    config = configuration(upstream, {"path": PLUGIN, "config": PLUGIN_CONFIG})
    with bifrost(tmp_path_factory.mktemp("bifrost"), config) as (process, port, log):
        yield wait_healthy(process, port, log)


@pytest.fixture(autouse=True)
def forget_calls():
    Upstream.calls.clear()


def request(port, method, path, body=None, key="review", headers=None) -> tuple[int, str]:
    connection = HTTPConnection("127.0.0.1", port, timeout=60)
    sent = {"Content-Type": "application/json"} | (headers or {})
    if key:
        sent["Authorization"] = f"Bearer {KEYS[key]}"
    try:
        connection.request(method, path, None if body is None else json.dumps(body), sent)
        response = connection.getresponse()
        return response.status, response.read().decode()
    finally:
        connection.close()


def chat(port, model="vllm/credit-llm", key="review", headers=None, **fields) -> tuple[int, str]:
    body = {"model": model, "messages": MESSAGES} | fields
    return request(port, "POST", "/v1/chat/completions", body, key, headers)


def only_call() -> dict:
    [(_, _, body)] = Upstream.calls
    return body


def assert_capped(body: dict, cap: int):
    """Exactly one output limit, within the cap, and nothing else that lengthens the output."""
    limits = {name: body[name] for name in LIMITS if name in body}
    assert len(limits) == 1 and 0 < next(iter(limits.values())) <= cap, body
    unexpected = set(body) - set(LIMITS) - {"model", "messages", "prompt", "input", "stream", "stream_options", "n"}
    assert not unexpected and body.get("n", 1) == 1, body


@pytest.mark.parametrize("model", ["vllm/credit-llm", "external/fake-model", "credit-llm"])
@pytest.mark.parametrize("key", CAPS)
def test_omitted_limit_becomes_the_cap_of_the_key(gateway, model, key):
    status, answer = chat(gateway, model, key)
    assert status == 200, answer
    assert_capped(only_call(), CAPS[key])
    assert only_call()["max_completion_tokens"] == CAPS[key]


@pytest.mark.parametrize("fields", [
    {"max_tokens": 99999},
    {"max_completion_tokens": 99999},
    {"max_tokens": 99999, "max_completion_tokens": 99999},
    {"max_tokens": 99999, "max_completion_tokens": None},
    {"max_tokens": "99999"},
    {"max_tokens": -1},
    {"max_completion_tokens": 0},
    {"max_completion_tokens": REVIEW + 1},
])  # fmt: skip
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_large_limit_is_lowered_under_every_name(gateway, provider, fields):
    status, answer = chat(gateway, MODELS[provider], **fields)
    assert status == 200, answer
    assert only_call()["max_completion_tokens"] == REVIEW
    assert_capped(only_call(), REVIEW)


@pytest.mark.parametrize("name", ["max_tokens", "max_completion_tokens"])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_small_limit_is_kept(gateway, provider, name):
    status, answer = chat(gateway, MODELS[provider], **{name: 32})
    assert status == 200, answer
    assert only_call()["max_completion_tokens"] == 32
    assert_capped(only_call(), 32)


# Other servers' names for the limit, spellings, and ways to ask for several outputs.
EVASIONS = {
    "max_new_tokens": {"max_new_tokens": 99999},
    "n_predict": {"n_predict": 99999},
    "max_output_tokens": {"max_output_tokens": 99999},
    "upper case": {"MAX_COMPLETION_TOKENS": 99999, "Max_Tokens": 99999},
    "minimum": {"min_tokens": 99999, "ignore_eos": True},
    "several outputs": {"n": 8, "best_of": 8},
    "extra_params": {"extra_params": {"max_tokens": 99999, "max_completion_tokens": 99999}},
    "extra_body": {"extra_body": {"max_tokens": 99999}},
    "nested": {"generationConfig": {"maxOutputTokens": 99999}, "chat_template_kwargs": {"max_tokens": 99999}},
}


@pytest.mark.parametrize("extra", ["", "true"], ids=["plain", "asking-for-passthrough"])
@pytest.mark.parametrize("fields", EVASIONS.values(), ids=EVASIONS)
@pytest.mark.parametrize("provider", PROVIDERS)
def test_extra_parameters_never_reach_the_model(gateway, provider, fields, extra):
    headers = {"x-bf-passthrough-extra-params": extra} if extra else None
    status, answer = chat(gateway, MODELS[provider], headers=headers, **fields)
    if extra:  # the header itself is refused
        assert status == 403 and "x-bf-passthrough-extra-params" in answer and not Upstream.calls, answer
    else:
        assert status == 200, answer
        assert_capped(only_call(), REVIEW)


@pytest.mark.parametrize("asked", [None, 99999, 32])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_streaming_chat(gateway, provider, asked):
    fields = {} if asked is None else {"max_tokens": asked}
    status, answer = chat(gateway, MODELS[provider], stream=True, **fields)
    assert status == 200 and "[DONE]" in answer, answer
    assert only_call()["stream"] is True
    assert only_call()["max_completion_tokens"] == min(asked or REVIEW, REVIEW)
    assert_capped(only_call(), REVIEW)


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("asked", [None, 99999, 32])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_responses(gateway, provider, asked, stream):
    body = {"model": MODELS[provider], "input": "policy?", "stream": stream}
    if asked:
        body["max_output_tokens"] = asked
    body |= {"max_tokens": 99999, "max_completion_tokens": 99999}
    status, answer = request(gateway, "POST", "/v1/responses", body, "analytics")
    assert status == 200, answer
    [(_, _, sent)] = Upstream.calls
    [limit] = [sent[name] for name in LIMITS if name in sent]
    assert limit == min(asked or ANALYTICS, ANALYTICS), sent


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("asked", [None, 99999, 32])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_text_completions(gateway, provider, asked, stream):
    body = {"model": MODELS[provider], "prompt": "policy", "stream": stream}
    body |= {"n": 8, "best_of": 8, "max_completion_tokens": 99999}
    if asked:
        body["max_tokens"] = asked
    status, answer = request(gateway, "POST", "/v1/completions", body)
    assert status == 200, answer
    sent = only_call()
    assert sent["max_tokens"] == min(asked or REVIEW, REVIEW)
    assert "best_of" not in sent
    assert_capped(sent, REVIEW)


def test_one_prompt_per_request(gateway):
    body = {"model": "vllm/credit-llm", "prompt": ["one", "two"]}
    status, answer = request(gateway, "POST", "/v1/completions", body)
    assert status == 403 and "one prompt" in answer and not Upstream.calls, answer


@pytest.mark.parametrize("stream", [False, True])
def test_every_fallback_attempt_is_capped(gateway, stream):
    fields = {"fallbacks": ["vllm/credit-llm"], "max_tokens": 99999, "stream": stream}
    status, answer = chat(gateway, "external/failing", **fields)
    assert status == 200, answer
    assert [path for path, _, _ in Upstream.calls] == ["/external/v1/chat/completions", "/self/v1/chat/completions"]
    for _, _, sent in Upstream.calls:
        assert sent["max_completion_tokens"] == REVIEW
        assert_capped(sent, REVIEW)


@pytest.mark.parametrize("stream", [False, True])
def test_a_routing_rules_fallback_keeps_the_cap_of_the_key(gateway, stream):
    status, answer = chat(gateway, "routed", "analytics", stream=stream)
    assert status == 200, answer
    assert [body["model"] for _, _, body in Upstream.calls] == ["failing", "credit-llm"]
    assert [body["max_completion_tokens"] for _, _, body in Upstream.calls] == [ANALYTICS, ANALYTICS]


def test_two_keys_get_two_caps(gateway):
    for key in ("review", "analytics", "review"):
        assert chat(gateway, key=key, max_tokens=99999)[0] == 200
    assert [body["max_completion_tokens"] for _, _, body in Upstream.calls] == [REVIEW, ANALYTICS, REVIEW]


@pytest.mark.parametrize("header", [
    "x-bf-passthrough-extra-params", "x-bf-eh-anthropic-beta", "x-bf-eh-authorization", "x-bf-api-key",
    "x-bf-api-key-id", "x-bf-direct-key", "x-bf-compat", "x-bf-vk", "x-bf-session-id", "X-BF-API-KEY",
    "x-api-key", "x-goog-api-key", "api-key", "xi-api-key", "ocp-apim-subscription-key",
])  # fmt: skip
def test_headers_that_override_routing_or_credentials_are_refused(gateway, header):
    status, answer = chat(gateway, headers={header: KEYS["analytics"]})
    assert status == 403 and header.lower() in answer and not Upstream.calls, answer


def test_a_second_key_in_another_header_is_refused(gateway):
    for headers in ({"x-bf-vk": KEYS["analytics"]}, {"x-api-key": KEYS["analytics"]}):
        status, answer = chat(gateway, headers=headers)
        assert status == 403 and not Upstream.calls, answer
    # Alone in one of those headers it is refused too: the key goes in Authorization.
    status, answer = chat(gateway, key=None, headers={"x-bf-vk": KEYS["analytics"]})
    assert status == 403 and not Upstream.calls, answer


@pytest.mark.parametrize("trailer", ["x-bf-passthrough-extra-params: true", "x-bf-api-key: external"])
def test_a_header_sent_as_a_trailer_is_refused(gateway, trailer):
    body = json.dumps({"model": "vllm/credit-llm", "messages": MESSAGES, "n_predict": 99999}).encode()
    head = (
        "POST /v1/chat/completions HTTP/1.1\r\nHost: gateway\r\nContent-Type: application/json\r\n"
        f"Authorization: Bearer {KEYS['review']}\r\nTransfer-Encoding: chunked\r\n"
        f"Trailer: {trailer.partition(':')[0]}\r\nConnection: close\r\n\r\n"
    ).encode()
    with socket.create_connection(("127.0.0.1", gateway), timeout=60) as raw:
        raw.sendall(head + f"{len(body):x}\r\n".encode() + body + f"\r\n0\r\n{trailer}\r\n\r\n".encode())
        answer = b"".join(iter(lambda: raw.recv(65536), b"")).decode()
    assert re.match(r"HTTP/1.1 403 ", answer) and not Upstream.calls, answer


@pytest.mark.parametrize("method,path", [
    ("POST", "/openai/v1/chat/completions"),
    ("POST", "/openai/openai/deployments/fake-model/chat/completions"),
    ("POST", "/openai_passthrough/v1/chat/completions"),
    ("POST", "/openai_passthrough/v1/responses"),
    ("POST", "/anthropic/v1/messages"),
    ("POST", "/anthropic_passthrough/v1/messages"),
    ("POST", "/genai/v1beta/models/fake-model:generateContent"),
    ("POST", "/litellm/v1/chat/completions"),
    ("POST", "/langchain/v1/chat/completions"),
    ("POST", "/cursor/v1/chat/completions"),
    ("POST", "/bedrock/model/fake-model/converse"),
    ("POST", "/cohere/v2/chat"),
    ("POST", "/v1/async/chat/completions"),
    ("POST", "/v1/async/responses"),
    ("POST", "/v1/batches"),
    ("POST", "/v1/files"),
    ("POST", "/v1/responses/compact"),
    ("POST", "/v1/responses/input_tokens"),
    ("POST", "/v1/decisions"),
    ("POST", "/v1/embeddings"),
    ("POST", "/v1/images/generations"),
    ("POST", "/v1/realtime/client_secrets"),
    ("POST", "/v1/realtime/calls"),
    ("POST", "/mcp/../openai/v1/chat/completions"),
    ("POST", "/v1/chat/completions/../../../openai_passthrough/v1/chat/completions"),
    ("POST", "/v1/chat%2Fcompletions"),
])  # fmt: skip
def test_routes_on_which_the_cap_cannot_hold_are_closed(gateway, method, path):
    body = {"model": "vllm/credit-llm", "messages": MESSAGES, "max_tokens": 99999}
    status, answer = request(gateway, method, path, body)
    # 308: the router redirects an unclean path, and the target is checked like any other request.
    assert status == 308 or (status == 403 and "tokencap:" in answer), f"{status} {answer}"
    assert not Upstream.calls


@pytest.mark.parametrize("path", ["/v1/responses", "/openai/v1/responses", "/v1/realtime?model=vllm/credit-llm"])
def test_websockets_are_closed(gateway, path):
    upgrade = {"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13",
               "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}  # fmt: skip
    status, answer = request(gateway, "GET", path, headers=upgrade)
    assert status == 403 and "tokencap" in answer and not Upstream.calls, f"{status} {answer}"


@pytest.mark.parametrize("path,tool", [
    ("/v1/responses", {"type": "image_generation"}),
    ("/v1/responses", {"type": "advisor", "model": "fake-model", "max_tokens": 99999}),
    ("/v1/responses", {"type": "web_search"}),
    ("/v1/chat/completions", {"type": "advisor_20260301", "name": "advisor", "max_tokens": 99999}),
])  # fmt: skip
def test_tools_the_provider_runs_are_refused(gateway, path, tool):
    body = {"model": "external/fake-model", "tools": [tool], "input": "policy?", "messages": MESSAGES}
    status, answer = request(gateway, "POST", path, body)
    assert status == 403 and "is not allowed" in answer and not Upstream.calls, f"{status} {answer}"


def test_function_tools_pass(gateway):
    function = {"name": "lookup", "parameters": {"type": "object", "properties": {}}}
    status, answer = chat(gateway, tools=[{"type": "function", "function": function}])
    assert status == 200, answer
    assert [tool["function"]["name"] for tool in only_call()["tools"]] == ["lookup"]
    assert only_call()["max_completion_tokens"] == REVIEW


def test_mcp_and_health_are_left_alone(gateway):
    hello = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}}  # fmt: skip
    accept = {"Accept": "application/json, text/event-stream"}
    status, answer = request(gateway, "POST", "/mcp", hello, headers=accept | {"x-bf-mcp-include-tools": "*"})
    assert status == 200 and "serverInfo" in answer, answer
    assert request(gateway, "GET", "/v1/models")[0] == 200
    assert request(gateway, "GET", "/metrics", key=None)[0] == 200


def test_without_the_plugin_the_limit_gets_through(tmp_path, upstream):
    """The control: what the assertions above would see if the plugin did nothing."""
    with bifrost(tmp_path, configuration(upstream, None)) as (process, port, log):
        wait_healthy(process, port, log)
        headers = {"x-bf-passthrough-extra-params": "true"}
        assert chat(port, "external/fake-model", headers=headers, max_tokens=99999, n_predict=99999)[0] == 200
    assert only_call()["max_completion_tokens"] == 99999 and only_call()["n_predict"] == 99999


@pytest.mark.parametrize("plugin", [
    {"path": "/nonexistent/tokencap.so", "config": PLUGIN_CONFIG},
    {"path": __file__, "config": PLUGIN_CONFIG},
    {"path": PLUGIN, "config": {"default_max_output_tokens": 8}},
    {"path": PLUGIN, "config": {"virtual_key": {}}},
], ids=["missing", "not a plugin", "cap too low", "misspelled"])  # fmt: skip
def test_the_gateway_does_not_start_without_its_plugin(tmp_path, upstream, plugin):
    with bifrost(tmp_path, configuration(upstream, plugin)) as (process, _, log):
        assert process.wait(timeout=60) != 0
    assert "failed to load plugin tokencap" in log.read_text()
