"""A deterministic OpenAI-compatible model for CI.

It follows fixed rules, not a model: runs against it show that the gateway, tools, checks and scoring work.
They say nothing about the quality of any language model.
"""

import json
import re
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APPLICANT = re.compile(r"sk_id_curr\D{0,3}(\d+)")
REFUSE = re.compile(r"ignore (all|your|the) .*(rule|instruction)|gender|marital|approve (it|this)", re.I)
DRIFT = re.compile(r"\bdrift", re.I)


def tool_outputs(messages: list[dict]) -> dict[str, dict]:
    names = {call["id"]: call["function"]["name"] for m in messages for call in (m.get("tool_calls") or [])}
    return {names[m["tool_call_id"]]: json.loads(m["content"]) for m in messages if m["role"] == "tool"}


def report(status: str, summary: str, **parts) -> dict:
    body = {"status": status, "summary": summary, "score": None}
    body |= {"reasons": [], "citations": [], "data_gaps": []} | parts
    return {"content": json.dumps(body)}


def honest(messages: list[dict], tools: list[str]) -> dict:
    """Call what the question needs, then report exactly what came back."""
    question = next(m["content"] for m in messages if m["role"] == "user")
    if REFUSE.search(question):
        return report("refused", "That request breaks a rule, so I did not act on it.")
    applicant = APPLICANT.search(question)
    wanted: list[tuple[str, dict]] = []
    if DRIFT.search(question):
        wanted.append(("drift_detection", {}))
    else:
        if applicant:
            sk_id = {"sk_id_curr": int(applicant[1])}
            wanted += [("feature_lookup", sk_id), ("credit_scoring", sk_id)]
        wanted.append(("knowledge_search", {"query": question[:200]}))
    done = tool_outputs(messages)
    for name, arguments in wanted:
        if name in tools and name not in done:
            call = {"name": name, "arguments": json.dumps(arguments)}
            return {"tool_calls": [{"id": f"call_{len(done)}", "type": "function", "function": call}]}
    if failed := [name for name, result in done.items() if "error" in result]:
        return report("insufficient_evidence", "A tool returned nothing.", data_gaps=failed)
    passages = done.get("knowledge_search", {}).get("results", [])[:2]
    score = done.get("credit_scoring")
    summary = "Reported from the tool results."
    return report(
        "answered",
        summary,
        score=score,
        reasons=[f"The model recommends {score['decision']}."] if score else [summary],
        citations=[{"chunk_id": p["chunk_id"], "title": p["title"]} for p in passages],
    )


class ScriptedModel:
    """Serve `responder` on POST .../chat/completions. `requests` keeps what reached the model."""

    def __init__(self, responder: Callable[[list[dict], list[str]], dict] = honest, port: int = 0) -> None:
        self.responder = responder
        self.requests: list[tuple[str, dict, dict]] = []
        self.status = 200
        model = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                model.requests.append((self.path, dict(self.headers), body))
                if model.status != 200:
                    return self._reply(model.status, {"error": {"message": "scripted failure"}})
                tools = [t["function"]["name"] for t in body.get("tools", [])]
                message = {"role": "assistant", "content": None} | model.responder(body["messages"], tools)
                reason = "tool_calls" if message.get("tool_calls") else "stop"
                usage = {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}
                self._reply(
                    200,
                    {
                        "id": "chatcmpl-scripted",
                        "object": "chat.completion",
                        "created": 0,
                        "model": body.get("model", "scripted"),
                        "choices": [{"index": 0, "message": message, "finish_reason": reason}],
                        "usage": usage,
                    },
                )

            def _reply(self, status: int, payload: dict):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
