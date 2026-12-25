"""The chat model behind the gateway, and one structured call per role."""

import json
import os
from pathlib import Path

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI
from pydantic import BaseModel

from ai_platform.analytics.settings import require
from ai_platform.analytics.telemetry import Usage

PROMPTS = Path(__file__).with_name("prompts")


class ModelAnswerInvalid(RuntimeError):
    pass


def chat_model() -> BaseChatModel:
    return ChatOpenAI(
        base_url=require("LLM_BASE_URL"),
        api_key=require("GATEWAY_API_KEY"),
        model=os.environ.get("LLM_MODEL", "analytics"),
        use_responses_api=False,
        temperature=0,
        timeout=float(os.environ.get("LLM_TIMEOUT_SECONDS", "240")),
        max_retries=int(os.environ.get("LLM_MAX_RETRIES", "2")),
    )


def prompt(role: str, extra: str = "") -> str:
    shared = (PROMPTS / "shared.md").read_text()
    return "\n\n".join(filter(None, [(PROMPTS / f"{role}.md").read_text(), shared, extra]))


def delimit(tag: str, value) -> str:
    """Untrusted text and data travel as JSON inside a tag that they cannot close."""
    body = json.dumps(value, ensure_ascii=False, default=str).replace("<", "\\u003c")
    return f"<{tag}>\n{body}\n</{tag}>"


def ask(model: BaseChatModel, role: str, schema: type[BaseModel], system: str, user: str, retries: int):
    """A typed answer through plain tool calling, so a self-hosted model can serve it too."""
    structured = model.with_structured_output(schema, method="function_calling", include_raw=True)
    messages = [SystemMessage(system), HumanMessage(user)]
    error = None
    for _ in range(retries + 1):
        feedback = []
        if error:
            feedback = [HumanMessage(f"Your answer was not valid: {error}\nCall {schema.__name__} again.")]
        reply = structured.invoke(messages + feedback, config={"callbacks": [Usage(role)]})
        if reply["parsed"] is not None:
            return reply["parsed"]
        error = str(reply["parsing_error"] or "no tool call was made")[:600]
    raise ModelAnswerInvalid(f"{role} gave no valid {schema.__name__}: {error}")
