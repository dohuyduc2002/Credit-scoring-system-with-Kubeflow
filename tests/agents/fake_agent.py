"""Stands in for kagent in tests: an official a2a-sdk server whose agent is the local tool loop.

It runs the real prompts, gateway, keys and MCP servers with whatever model the gateway reaches. It is not
kagent, so kagent's behaviour is not covered by tests that use it.
"""

from a2a.helpers import new_task_from_user_message
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, Part
from starlette.applications import Starlette

from ai_platform.agents.evals.__main__ import loop_target
from ai_platform.agents.evals.loop import run_agent

PATH = "/agents/credit-agents/credit-coordinator"


class Agent(AgentExecutor):
    def __init__(self, gateway_url: str, prompts) -> None:
        self.target = loop_target(gateway_url, prompts, "credit-llm")
        self.message_ids: list[str] = []
        self.users: list[str] = []

    async def execute(self, context, event_queue):
        self.message_ids.append(context.message.message_id)
        self.users.append(context.call_context.state["headers"].get("x-user-id"))
        task = context.current_task or new_task_from_user_message(context.message)
        await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)
        await updater.start_work()
        t = self.target
        try:
            run = await run_agent(
                context.get_user_input(), t.system, t.llm_url, t.llm_key, t.model, t.toolsets
            )
        except Exception:
            await updater.failed()
            return
        await updater.add_artifact([Part(text=run.text)])
        await updater.complete()

    async def cancel(self, context, event_queue):
        raise NotImplementedError


def agent_app(agent: Agent):
    card = AgentCard(name="credit-coordinator", capabilities=AgentCapabilities())
    handler = DefaultRequestHandler(agent, InMemoryTaskStore(), card)
    return Starlette(routes=create_jsonrpc_routes(handler, PATH))
