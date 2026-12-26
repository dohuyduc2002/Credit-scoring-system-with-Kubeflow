"""The streamed features as the batch layer computes them: the source's current rows loaded into
bronze, then the dbt model gold.feat_applicant_credit itself."""

from __future__ import annotations

import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from data_platform.db import apply_clickhouse_ddl, clickhouse
from data_platform.streaming import source
from data_platform.streaming.core import APPLICATION_FEATURES, BUREAU_FEATURES

ROOT = Path(__file__).resolve().parents[3]


def load_bronze() -> None:
    client = clickhouse()
    apply_clickhouse_ddl(client)
    with source.connect() as conn:
        for table, generated in source.SOURCE_TABLES.items():
            cursor = conn.execute(f"SELECT * FROM record.{table}")
            columns = [column.name for column in cursor.description]
            rows = cursor.fetchall()
            client.command(f"TRUNCATE TABLE bronze.{generated}")
            stamp = datetime.now(UTC)
            client.insert(
                f"bronze.{generated}",
                [[*row, "e2e", "e2e", stamp] for row in rows],
                column_names=[*columns, "_batch_id", "_source_file", "_ingested_at"],
            )


def read(table: str, features: tuple[str, ...]) -> dict[int, tuple]:
    result = clickhouse().query(f"SELECT sk_id_curr, {', '.join(features)} FROM {table}")
    return {row[0]: tuple(row[1:]) for row in result.result_rows}


def dbt_features(work: Path) -> tuple[dict[int, tuple], dict[int, tuple]]:
    """(application features, bureau features) by applicant, from one dbt run."""
    load_bronze()
    env = os.environ | {"DBT_TARGET_PATH": str(work / "dbt-target"),
                        "DBT_LOG_PATH": str(work / "dbt-logs")}  # fmt: skip
    env.pop("UV_PROJECT_ENVIRONMENT", None)
    env.pop("VIRTUAL_ENV", None)
    if "STREAMING_DBT_VENV" in env:
        env["UV_PROJECT_ENVIRONMENT"] = env["STREAMING_DBT_VENV"]
    done = subprocess.run(
        ["uv", "run", "--project", ROOT / "data_platform", "--frozen", "dbt", "run",
         "--project-dir", ROOT / "data_platform/dbt", "--profiles-dir", ROOT / "data_platform/dbt",
         "--select", "+feat_applicant_credit", "--full-refresh"],
        env=env, capture_output=True, text=True, timeout=300,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout[-4000:] + done.stderr[-2000:]
    return tuple(
        read("gold.feat_applicant_credit", features)
        for features in (APPLICATION_FEATURES, BUREAU_FEATURES)
    )


def stream_applications() -> dict[int, tuple]:
    return read("stream.application_features FINAL", APPLICATION_FEATURES)


def stream_features() -> dict[int, tuple]:
    return read("stream.bureau_features FINAL", BUREAU_FEATURES)


def application_differences(expected: dict[int, tuple]) -> dict[int, tuple]:
    """Applicants whose streamed application is not exactly the batch one. The stream may hold
    more applicants than gold: a deleted application keeps its last row."""
    actual = stream_applications()
    return {key: (row, actual.get(key)) for key, row in expected.items() if actual.get(key) != row}


def differences(expected: dict[int, tuple]) -> dict[int, tuple]:
    """Applicants whose streamed bureau features are not exactly the batch ones.

    An applicant the stream never saw has no bureau credit at all, which the batch row
    states as zeros and a null maximum.
    """
    actual = stream_features()
    empty = (0.0, 0.0, 0.0, 0.0, 0.0, None)
    assert set(actual) <= set(expected), set(actual) - set(expected)
    return {
        key: (row, actual.get(key))
        for key, row in expected.items()
        if actual.get(key, empty) != row
    }
