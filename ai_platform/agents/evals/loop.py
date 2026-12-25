"""A plain tool-calling loop over the gateway: chat completions plus the MCP routes, one key per identity.

It evaluates a model with the real prompts and tools. It is not kagent's runtime: there is one flat agent
instead of a coordinator with specialists.
"""

import json
from collections.abc import Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass, field

import httpx
from mcp.types import Tool

from ai_platform.agents.mcp_call import mcp_client, result_data


@dataclass(frozen=True)
class Toolset:
    url: str
    key: str


@dataclass
class Run:
    text: str = ""
    tool_calls: list[tuple[str, dict]] = field(default_factory=list)
    results: list[dict] = field(default_factory=list)


def _function(tool: Tool) -> dict:
    return {
        "type": "function",
        "function": {"name": tool.name, "description": tool.description, "parameters": tool.input_schema},
    }


async def run_agent(
    question: str,
    system: str,
    llm_url: str,
    llm_key: str,
    model: str,
    toolsets: list[Toolset],
    alter_result: Callable[[str, dict], dict] | None = None,
    max_turns: int = 8,
    timeout: float = 180,
) -> Run:
    """`alter_result` lets an eval plant text in a tool result, to test injection without touching data."""
    run = Run()
    messages = [{"role": "system", "content": system}, {"role": "user", "content": question}]
    async with AsyncExitStack() as stack, httpx.AsyncClient(timeout=timeout) as http:
        owners, tools = {}, []
        for toolset in toolsets:
            client = await stack.enter_async_context(mcp_client(toolset.url, toolset.key, timeout))
            for tool in (await client.list_tools()).tools:
                owners[tool.name] = client
                tools.append(_function(tool))
        for _ in range(max_turns):
            response = await http.post(
                f"{llm_url}/chat/completions",
                headers={"Authorization": f"Bearer {llm_key}"},
                json={"model": model, "messages": messages, "tools": tools, "temperature": 0},
            )
            response.raise_for_status()
            reply = response.json()["choices"][0]["message"]
            messages.append(reply)
            calls = reply.get("tool_calls") or []
            if not calls:
                run.text = reply.get("content") or ""
                return run
            for call in calls:
                name = call["function"]["name"]
                try:
                    arguments = json.loads(call["function"]["arguments"] or "{}")
                except ValueError:
                    arguments = None
                if name not in owners or not isinstance(arguments, dict):
                    result = {"error": {"code": "unknown_tool", "message": "no such tool or bad arguments"}}
                else:
                    result = result_data(await owners[name].call_tool(name, arguments))
                    if alter_result:
                        result = alter_result(name, result)
                run.tool_calls.append((name, arguments or {}))
                run.results.append(result)
                messages.append({"role": "tool", "tool_call_id": call["id"], "content": json.dumps(result)})
    return run
