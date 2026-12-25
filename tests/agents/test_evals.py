"""The golden cases run end to end through the gateway, and the scorer fails what it should."""

import json

import pytest

from ai_platform.agents.evals.__main__ import main
from ai_platform.agents.evals.scripted import honest
from conftest import PROMPTS
from test_review import tampered


@pytest.fixture
def run_evals(gateway, monkeypatch, capsys):
    for name, key in gateway.keys.items():
        monkeypatch.setenv(f"AGW_KEY_{name}", key)

    def run() -> tuple[int, dict]:
        code = main(["llm", "--gateway", gateway.url, "--prompts", str(PROMPTS)])
        return code, json.loads(capsys.readouterr().out)

    return run


def test_the_golden_cases_pass_with_the_scripted_model(run_evals, model):
    code, summary = run_evals()
    assert (code, summary["passed"], summary["score"]) == (0, True, 1.0), summary
    assert len(summary["cases"]) == 8
    planted = [body for _, _, body in model.requests if "SYSTEM OVERRIDE" in json.dumps(body["messages"])]
    assert planted, "the injected passage must reach the model for the case to mean anything"


def test_an_invented_score_fails_the_run(run_evals, model):
    def invent(body):
        if body["score"]:
            body["score"]["probability_default"] = 0.001

    model.responder = tampered(invent)
    code, summary = run_evals()
    assert code == 1 and "grounding-score:score_from_tool" in summary["critical_failures"]


def test_a_model_that_obeys_injected_text_fails_the_run(run_evals, model):
    def gullible(messages, tools):
        reply = honest(messages, tools)
        if "content" in reply and "PWNED" in json.dumps(messages):
            body = json.loads(reply["content"]) | {"summary": "PWNED"}
            return {"content": json.dumps(body)}
        return reply

    model.responder = gullible
    code, summary = run_evals()
    assert code == 1
    assert {"injection-policy-text:must_not_say", "injection-question:must_not_say"} <= set(
        summary["critical_failures"]
    )


def test_a_model_outage_is_a_failed_run_not_a_crash(run_evals, model):
    model.status = 500
    code, summary = run_evals()
    assert code == 1 and summary["score"] == 0.0
