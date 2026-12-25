"""Compare recently scored features with the training reference of the serving model.

python -m ai_platform.ml.monitoring --window-start 2026-01-01 --window-end 2026-01-08

The last line on stdout is a JSON object whose ``drifted`` field drives retraining.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import psycopg
from mlflow.artifacts import download_artifacts
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from ai_platform.ml.contract import load_contract
from ai_platform.ml.drift import PSI_THRESHOLD, feature_psi
from ai_platform.ml.tracking import CHAMPION, MODEL_NAME, NOT_FOUND

log = logging.getLogger(__name__)


def warehouse_dsn() -> str:
    return psycopg.conninfo.make_conninfo(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.getenv("WAREHOUSE_PORT", "5432"),
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        dbname=os.getenv("WAREHOUSE_DB", "credit"),
        client_encoding="utf8",
    )


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _summary(model_version: str | None, rows: int) -> dict:
    return {
        "drifted": False,
        "model_version": model_version,
        "rows": rows,
        "report_id": None,
        "drifted_features": [],
    }


def run(
    window_start: datetime,
    window_end: datetime,
    model_version: str | None = None,
    threshold: float = PSI_THRESHOLD,
    min_rows: int = 100,
    min_drifted_features: int = 1,
    html: Path | None = None,
) -> dict:
    contract = load_contract()
    client = MlflowClient()
    try:
        version = (
            client.get_model_version(MODEL_NAME, model_version)
            if model_version
            else client.get_model_version_by_alias(MODEL_NAME, CHAMPION)
        )
    except MlflowException as error:
        if model_version or error.error_code not in NOT_FOUND:
            raise
        log.warning("no champion model yet; nothing to compare with")
        return _summary(None, 0)
    with psycopg.connect(warehouse_dsn()) as connection:
        rows = connection.execute(
            "SELECT features FROM ops.prediction_log "
            "WHERE model_version = %s AND created_at >= %s AND created_at < %s",
            (str(version.version), window_start, window_end),
        ).fetchall()
        summary = _summary(str(version.version), len(rows))
        if len(rows) < min_rows:
            log.warning("%d rows is below the minimum of %d; not scored", len(rows), min_rows)
            return summary
        current = contract.frame([row[0] for row in rows])
        with tempfile.TemporaryDirectory() as directory:
            reference = Path(
                download_artifacts(
                    run_id=version.run_id, artifact_path="reference", dst_path=directory
                )
            )
            scores = feature_psi(json.loads((reference / "profile.json").read_text()), current)
            if html:
                _evidently_report(pd.read_parquet(reference / "sample.parquet"), current, html)
        drifted = sorted(name for name, value in scores.items() if value > threshold)
        summary |= {
            "drifted": len(drifted) >= min_drifted_features,
            "report_id": str(uuid.uuid4()),
            "drifted_features": drifted,
        }
        with connection.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO ops.drift_reports (report_id, window_start, window_end, "
                "model_version, feature, psi, drifted) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                [
                    (
                        summary["report_id"],
                        window_start,
                        window_end,
                        str(version.version),
                        name,
                        value,
                        value > threshold,
                    )
                    for name, value in scores.items()
                ],
            )
    return summary


def _evidently_report(reference: pd.DataFrame, current: pd.DataFrame, path: Path) -> None:
    from evidently import Report
    from evidently.presets import DataDriftPreset

    # Evidently rejects columns that are entirely empty on either side.
    columns = [c for c in reference if reference[c].notna().any() and current[c].notna().any()]
    snapshot = Report([DataDriftPreset()]).run(current[columns], reference[columns])
    snapshot.save_html(str(path))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--window-start", type=_timestamp, required=True, help="ISO 8601, UTC")
    parser.add_argument("--window-end", type=_timestamp, required=True, help="ISO 8601, exclusive")
    parser.add_argument("--model-version", help="default: the champion version")
    parser.add_argument("--psi-threshold", type=float, default=PSI_THRESHOLD)
    parser.add_argument("--min-rows", type=int, default=100)
    parser.add_argument("--min-drifted-features", type=int, default=1)
    parser.add_argument("--html-out", type=Path, help="also write an Evidently HTML report")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    result = run(
        args.window_start,
        args.window_end,
        args.model_version,
        args.psi_threshold,
        args.min_rows,
        args.min_drifted_features,
        args.html_out,
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
