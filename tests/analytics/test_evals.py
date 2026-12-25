"""The golden cases against the scripted model, and the opt-in smoke run."""

import pytest

from ai_platform.analytics import smoke
from ai_platform.analytics.evals.runner import evaluate


def test_golden_cases_pass_with_the_scripted_model(model, semantic):
    results = evaluate(model, semantic)
    assert len(results) == 8 and not any(results.values()), results


def test_smoke_refuses_to_run_without_a_model_endpoint(monkeypatch):
    monkeypatch.delenv("LLM_BASE_URL", raising=False)
    monkeypatch.delenv("GATEWAY_API_KEY", raising=False)
    with pytest.raises(SystemExit, match="LLM_BASE_URL"):
        smoke.main()


def test_smoke_passes_every_role_and_stops_before_publishing(model, semantic, capsys, monkeypatch):
    monkeypatch.setattr("sys.argv", ["smoke"])
    smoke.main(model, semantic)
    out = capsys.readouterr().out
    assert '"reached": "publish"' in out and '"viz"' in out and '"input"' in out
