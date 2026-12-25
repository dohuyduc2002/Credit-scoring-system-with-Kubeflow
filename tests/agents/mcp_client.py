"""Call tools the way an MCP host does: the official client over streamable HTTP."""

import asyncio
import json

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from conftest import TOKEN


def session(base_url: str, action, token: str = TOKEN, path: str = "/mcp"):
    async def run():
        async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=20) as http:
            async with Client(streamable_http_client(f"{base_url}{path}", http_client=http)) as client:
                return await action(client)

    return asyncio.run(run())


def call(base_url: str, tool: str, arguments: dict):
    return session(base_url, lambda client: client.call_tool(tool, arguments))


def tool_names(base_url: str) -> set[str]:
    return {tool.name for tool in session(base_url, lambda client: client.list_tools()).tools}


def error_of(result) -> dict:
    assert result.is_error, result
    text = result.content[0].text
    return json.loads(text[text.index("{") :])["error"]
