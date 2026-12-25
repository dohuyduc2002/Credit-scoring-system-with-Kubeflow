"""The semantic-mcp client: governed metrics over streamable HTTP, read-only."""

import json

from langchain_core.tools import BaseTool, ToolException
from langchain_mcp_adapters.client import MultiServerMCPClient

from ai_platform.analytics.loop import run as run_async


class QueryRefused(RuntimeError):
    """The server refused the call; the message carries its error code."""


class SemanticLayer:
    def __init__(self, url: str, token: str, timeout: float = 60) -> None:
        self.client = MultiServerMCPClient(
            {
                "semantic": {
                    "transport": "streamable_http",
                    "url": url,
                    "headers": {"Authorization": f"Bearer {token}"},
                    "timeout": timeout,
                }
            },
            handle_tool_errors=False,
        )
        self._tools: dict[str, BaseTool] = {}

    async def tools(self) -> dict[str, BaseTool]:
        if not self._tools:
            self._tools = {tool.name: tool for tool in await self.client.get_tools()}
        return self._tools

    async def acall(self, name: str, arguments: dict) -> dict:
        tool = (await self.tools())[name]
        try:
            message = await tool.ainvoke({"type": "tool_call", "id": name, "name": name, "args": arguments})
        except ToolException as error:
            raise QueryRefused(str(error)[:500]) from None
        structured = (message.artifact or {}).get("structured_content")
        if structured is None:
            content = message.content
            structured = json.loads(content if isinstance(content, str) else content[0]["text"])
        return structured

    def call(self, name: str, arguments: dict) -> dict:
        return run_async(self.acall(name, arguments))

    def list_metrics(self) -> dict:
        return self.call("list_metrics", {})

    def search_context(self, question: str, limit: int) -> dict:
        return self.call("search_context", {"question": question, "limit": limit})

    def query(self, query: dict) -> dict:
        return self.call("query_metric", {k: v for k, v in query.items() if v not in (None, [])})
