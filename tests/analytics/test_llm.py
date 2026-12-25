"""The real ChatOpenAI client against a local OpenAI-compatible stand-in: what goes over the wire."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from ai_platform.analytics.evals.runner import evaluate
from ai_platform.analytics.evals.scripted import HONEST, ROLES, tags


@pytest.fixture
def endpoint():
    """Answers chat completions with the scripted rules and keeps every request."""
    requests: list[tuple[str, dict, dict]] = []
    kinds = {"system": SystemMessage, "user": HumanMessage, "assistant": AIMessage}

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keeps connections open, as the gateway does

        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, {k.lower(): v for k, v in self.headers.items()}, body))
            names = [tool["function"]["name"] for tool in body["tools"]]
            schema = next(name for name in names if name in ROLES)
            messages = [
                ToolMessage("", tool_call_id="x")
                if m["role"] == "tool"
                else kinds[m["role"]](m.get("content") or "")
                for m in body["messages"]
            ]
            if schema == "Scope" and body["messages"][-1]["role"] != "tool":
                name, args = "list_metrics", {}
            else:
                name, args = schema, HONEST[ROLES[schema]](tags(messages))
            call = {
                "id": f"call-{len(requests)}",
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
            reply = json.dumps(
                {
                    "id": "1",
                    "object": "chat.completion",
                    "created": 0,
                    "model": body["model"],
                    "choices": [
                        {
                            "index": 0,
                            "finish_reason": "tool_calls",
                            "message": {"role": "assistant", "content": None, "tool_calls": [call]},
                        }
                    ],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}/analytics/v1", requests
    server.shutdown()
    server.server_close()


def test_the_client_speaks_plain_chat_completions_with_tools(endpoint, semantic, monkeypatch, tmp_path):
    from ai_platform.analytics.llm import chat_model

    url, requests = endpoint
    monkeypatch.setenv("LLM_BASE_URL", url)
    monkeypatch.setenv("GATEWAY_API_KEY", "gateway-key-0123456789")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.delenv("LLM_MODEL", raising=False)
    cases = tmp_path / "cases.yaml"
    case = {"id": "why", "question": "Why did the default rate change?"}
    cases.write_text(json.dumps([case | {"strategies": ["root-cause"], "metrics": ["default_rate"]}]))
    model = chat_model()
    assert evaluate(model, semantic, cases) == {"why": []}
    # The service keeps one client for all runs: a second run must not meet a dead connection.
    assert evaluate(model, semantic, cases) == {"why": []}
    paths = {path for path, _, _ in requests}
    assert paths == {"/analytics/v1/chat/completions"}
    assert {headers["authorization"] for _, headers, _ in requests} == {"Bearer gateway-key-0123456789"}
    assert {body["model"] for _, _, body in requests} == {"analytics"}
    assert all(body["tools"] and "response_format" not in body for _, _, body in requests)
