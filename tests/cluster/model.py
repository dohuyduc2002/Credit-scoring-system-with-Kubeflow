"""A scripted model behind the OpenAI wire format, for the cluster smoke test.

It drives one turn of the credit coordinator: delegate to the policy specialist, which searches the
policies, then report and cite the passage the search returned. No language model is involved.
"""

from __future__ import annotations

import json
import re
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

QUESTION = "What does the credit policy say about the affordability of the monthly instalment?"
# The search result reaches the model as JSON, sometimes encoded a second time.
CHUNK_ID = re.compile(r'chunk_id\\*"\s*:\s*\\*"([^"\\]+)')
TITLE = re.compile(r'title\\*"\s*:\s*\\*"([^"\\]+)')
CITATION = re.compile(r"CITE\[([^|\]]+)\|([^\]]+)\]")


def text(content: object) -> str:
    if isinstance(content, list):
        return "".join(part.get("text", "") for part in content if isinstance(part, dict))
    return str(content or "")


def arguments(tool: dict, value: str) -> dict:
    """`value` for every required text parameter of the tool."""
    schema = tool["function"].get("parameters") or {}
    properties = schema.get("properties") or {}
    wanted = schema.get("required") or list(properties)[:1]
    return {
        name: value for name in wanted if properties.get(name, {}).get("type", "string") == "string"
    }


def report(results: str) -> dict:
    found = CITATION.search(results)
    return {
        "status": "answered" if found else "insufficient_evidence",
        "summary": "The cited passage covers affordability." if found else "No passage was found.",
        "score": None,
        "reasons": ["The policy search returned the cited passage."] if found else [],
        "citations": [{"chunk_id": found[1], "title": found[2]}] if found else [],
        "data_gaps": [] if found else [results[:500]],
    }


def answer(body: dict) -> tuple[str | None, tuple[str, dict] | None]:
    """(text, None) or (None, (tool name, arguments)) for one chat completion request."""
    tools = {tool["function"]["name"]: tool for tool in body.get("tools") or []}
    messages = body.get("messages") or []
    results = "\n".join(text(m.get("content")) for m in messages if m.get("role") == "tool")
    search = next((name for name in tools if "knowledge_search" in name), None)
    delegate = next((name for name in tools if "policy" in name and "specialist" in name), None)
    if search:  # the policy specialist
        if not results:
            return None, (search, arguments(tools[search], QUESTION))
        chunk, title = CHUNK_ID.search(results), TITLE.search(results)
        if chunk and title:
            return f"CITE[{chunk[1]}|{title[1]}] This passage answers the question.", None
        return f"The search returned no passage: {results[:500]}", None
    if delegate:  # the coordinator
        if not results:
            return None, (delegate, arguments(tools[delegate], QUESTION))
        answered = any(
            call["function"]["name"] == "set_model_response"
            for m in messages
            for call in m.get("tool_calls") or []
        )
        if "set_model_response" in tools and not answered:
            return None, ("set_model_response", report(results))
        return json.dumps(report(results)), None
    return "ok", None


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.reply({"object": "list", "data": [{"id": "credit-llm", "object": "model"}]})

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        content, call = answer(body)
        print(
            json.dumps(
                {
                    "tools": [t["function"]["name"] for t in body.get("tools") or []],
                    "roles": [m.get("role") for m in body.get("messages") or []],
                    "stream": bool(body.get("stream")),
                    "response_format": (body.get("response_format") or {}).get("type"),
                    "call": call,
                    "text": (content or "")[:600],
                }
            ),
            flush=True,
        )
        message = {"role": "assistant", "content": content}
        if call:
            function = {"name": call[0], "arguments": json.dumps(call[1])}
            message["tool_calls"] = [
                {"index": 0, "id": f"call_{uuid.uuid4().hex}", "type": "function", "function": function}
            ]
        finish = "tool_calls" if call else "stop"
        usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        head = {"id": "smoke", "created": int(time.time()), "model": body.get("model")}
        if not body.get("stream"):
            choice = {"index": 0, "message": message, "finish_reason": finish}
            self.reply(head | {"object": "chat.completion", "choices": [choice], "usage": usage})
            return
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.end_headers()
        chunks = [
            {"choices": [{"index": 0, "delta": message, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {}, "finish_reason": finish}]},
            {"choices": [], "usage": usage},
        ]
        for chunk in chunks:
            event = head | {"object": "chat.completion.chunk"} | chunk
            self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
        self.wfile.write(b"data: [DONE]\n\n")

    def reply(self, data: dict) -> None:
        raw = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *args: object) -> None:
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
