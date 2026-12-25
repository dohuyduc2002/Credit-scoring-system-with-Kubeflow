"""Call MCP tools over streamable HTTP, with the caller's own gateway key."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CallToolResult


@asynccontextmanager
async def mcp_client(url: str, key: str, timeout: float) -> AsyncIterator[Client]:
    async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {key}"}, timeout=timeout) as http:
        async with Client(streamable_http_client(url, http_client=http)) as client:
            yield client


def result_data(result: CallToolResult) -> dict:
    """The tool's structured result, or `{"error": {...}}` as the MCP servers report failures."""
    text = result.content[0].text if result.content else ""
    if not result.is_error:
        # The text block is the server's JSON as written. agentgateway re-parses structuredContent and can
        # move a float by one ulp, so evidence read from it would differ from what the Credit API served.
        try:
            return json.loads(text)
        except ValueError:
            return result.structured_content or {}
    try:
        return {"error": json.loads(text[text.index("{") :])["error"]}
    except (ValueError, KeyError):
        return {"error": {"code": "tool_error", "message": text[:200]}}


def call_tools(url: str, key: str, calls: list[tuple[str, dict]], timeout: float = 20) -> list[dict]:
    """Run the calls in order on one session and return their results."""

    async def run() -> list[dict]:
        async with mcp_client(url, key, timeout) as client:
            return [result_data(await client.call_tool(name, arguments)) for name, arguments in calls]

    return asyncio.run(run())
