import json
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb

from ai_platform.ml import monitoring
from ai_platform.ml.contract import load_contract
from ai_platform.ml.drift import feature_psi, psi, reference_profile


def test_psi_is_zero_for_equal_shares_and_grows_with_shift(synthetic):
    contract = load_contract()
    profile = reference_profile(contract.frame(synthetic(4000, 1)), contract)
    assert psi([0.5, 0.5], [0.5, 0.5]) == 0
    stable = feature_psi(profile, contract.frame(synthetic(4000, 2)))
    assert max(stable.values()) < 0.1
    shifted = contract.frame(synthetic(4000, 3, shift=1.0))
    shifted["code_gender"] = "new-value"
    shifted["ext_source_2"] = None
    scores = feature_psi(profile, shifted)
    drifted = {name for name, value in scores.items() if value > 0.2}
    assert drifted == {"amt_income_total", "code_gender", "ext_source_2"}


def log_predictions(warehouse, rows, version, when):
    contract = load_contract()
    records = contract.frame(rows).astype(object)
    records = records.where(records.notna(), None).to_dict("records")
    with psycopg.connect(warehouse) as connection, connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO ops.prediction_log (request_id, model_name, model_version, probability, "
            "decision, features, created_at) VALUES (gen_random_uuid(), 'credit-underwriting', "
            "%s, 0.1, 'approve', %s, %s)",
            [(version, Jsonb(record), when) for record in records],
        )


def test_drift_job_reads_the_log_and_writes_a_report(
    warehouse, trained, tracking_uri, synthetic, tmp_path, capsys
):
    base = datetime(2030, 1, 1, tzinfo=UTC)
    version = trained["model_version"]
    log_predictions(warehouse, synthetic(1000, 11), version, base)
    log_predictions(warehouse, synthetic(1000, 12, shift=1.0), version, base + timedelta(days=1))

    def run(day, *extra):
        start = base + timedelta(days=day)
        monitoring.main(
            [
                f"--window-start={start.isoformat()}",
                f"--window-end={(start + timedelta(days=1)).isoformat()}",
                *extra,
            ]
        )
        return json.loads(capsys.readouterr().out.strip().splitlines()[-1])

    stable = run(0)
    assert stable["drifted"] is False and stable["rows"] == 1000
    html = tmp_path / "drift.html"
    moved = run(1, f"--html-out={html}")
    assert moved["drifted"] is True and moved["drifted_features"] == ["amt_income_total"]
    assert "amt_income_total" in html.read_text()
    empty = run(5)
    assert empty["drifted"] is False and empty["report_id"] is None

    with psycopg.connect(warehouse) as connection:
        rows = connection.execute(
            "SELECT feature, drifted FROM ops.drift_reports WHERE report_id = %s",
            (moved["report_id"],),
        ).fetchall()
    assert len(rows) == len(load_contract().features)
    assert [feature for feature, drifted in rows if drifted] == ["amt_income_total"]


@pytest.mark.parametrize("value", ["yesterday", ""])
def test_window_must_be_iso_8601(value):
    with pytest.raises(SystemExit):
        monitoring.main([f"--window-start={value}", "--window-end=2030-01-01"])


def test_no_champion_yet_is_not_drift(fresh_tracking):
    start = datetime(2030, 1, 1, tzinfo=UTC)
    result = monitoring.run(start, start + timedelta(days=1))
    assert result["drifted"] is False and result["model_version"] is None
