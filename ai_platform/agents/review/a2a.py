"""Client for the A2A v1 JSON-RPC endpoint kagent serves for one Agent."""

import json
import time
import uuid
from dataclasses import dataclass

import httpx

RUNNING = frozenset({"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"})
RETRY_STATUS = frozenset({502, 503, 504})


class AgentUnavailable(Exception):
    """The agent did not finish: unreachable, timed out, or the task failed (for example, no model)."""


@dataclass(frozen=True)
class AgentReply:
    task_id: str
    text: str
    data: dict | None


class A2AClient:
    def __init__(self, url: str, user: str, timeout: float, attempts: int = 3, backoff: float = 1.0):
        self.url = url
        self.headers = {"A2A-Version": "1.0", "X-User-Id": user}
        self.timeout = timeout
        self.attempts = attempts
        self.backoff = backoff

    def ask(self, message_id: str, text: str) -> AgentReply:
        """Send one message and wait for the finished task.

        Retries reuse `message_id`: kagent returns the task it already accepted instead of running twice.
        """
        message = {"messageId": message_id, "role": "ROLE_USER", "parts": [{"text": text}]}
        deadline = time.monotonic() + self.timeout
        with httpx.Client(headers=self.headers) as http:
            task = self._call(http, "SendMessage", {"message": message}, deadline).get("task")
            if not task:
                raise AgentUnavailable("the agent answered without a task")
            while task["status"]["state"] in RUNNING:
                time.sleep(min(self.backoff, max(0.0, deadline - time.monotonic())))
                task = self._call(http, "GetTask", {"id": task["id"]}, deadline)
        if task["status"]["state"] != "TASK_STATE_COMPLETED":
            raise AgentUnavailable(f"task ended as {task['status']['state']}")
        return _reply(task)

    def _call(self, http: httpx.Client, method: str, params: dict, deadline: float) -> dict:
        body = {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method, "params": params}
        for attempt in range(1, self.attempts + 1):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AgentUnavailable("timed out waiting for the agent")
            try:
                response = http.post(self.url, json=body, timeout=remaining)
                if response.status_code not in RETRY_STATUS:
                    response.raise_for_status()
                    payload = response.json()
                    if "error" in payload:
                        raise AgentUnavailable(f"{method} failed: {payload['error'].get('message')}")
                    return payload["result"]
                problem = f"HTTP {response.status_code}"
            except (httpx.HTTPError, ValueError) as error:
                problem = type(error).__name__
            if attempt < self.attempts:
                time.sleep(min(self.backoff * 2 ** (attempt - 1), max(0.0, deadline - time.monotonic())))
        raise AgentUnavailable(f"{method} failed after {self.attempts} attempts: {problem}")


def _reply(task: dict) -> AgentReply:
    """The result is the task's artifacts: a data part for structured output, otherwise text."""
    parts = [part for artifact in task.get("artifacts", []) for part in artifact.get("parts", [])]
    parts = [p for p in parts if not (p.get("metadata") or {}).get("kagent.dev/a2a/thought")]
    text = "".join(part.get("text", "") for part in parts)
    data = next((p["data"] for p in parts if isinstance(p.get("data"), dict) and "status" in p["data"]), None)
    if data is None:
        try:
            parsed = json.loads(text)
            data = parsed if isinstance(parsed, dict) else None
        except ValueError:
            pass
    return AgentReply(task_id=task["id"], text=text, data=data)
