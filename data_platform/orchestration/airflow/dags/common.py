"""Settings, assets and the subprocess bridge shared by every DAG.

Components run in their own virtualenvs (see infra/docker/airflow.Dockerfile), so DAG tasks call
their CLIs instead of importing them into Airflow's interpreter.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

import pendulum
from airflow.sdk import Asset

PROJECT_ROOT = Path(os.environ.get("CREDIT_PROJECT_ROOT") or Path(__file__).resolve().parents[4])
DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR") or PROJECT_ROOT / "data_platform/dbt")

BRONZE = Asset(name="credit_bronze", uri="x-credit://warehouse/bronze")
GOLD = Asset(name="credit_gold", uri="x-credit://warehouse/gold")
TRAINING_SNAPSHOT = Asset(name="credit_training_snapshot", uri="x-credit://lake/snapshots/training")

START_DATE = pendulum.datetime(2026, 1, 1, tz="UTC")
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=1),
}

log = logging.getLogger(__name__)


def python_for(component: str) -> str:
    """Interpreter of a component venv, e.g. ``DATA_PYTHON`` for ``data``."""
    return os.environ.get(f"{component.upper()}_PYTHON", f"/opt/venvs/{component}/bin/python")


def dbt_executable() -> str:
    return os.environ.get("DBT_EXECUTABLE") or str(Path(python_for("data")).with_name("dbt"))


def run_module(component: str, module: str, args: Sequence[str]) -> str:
    """Run ``python -m module args`` (or ``python -c``) in the component venv; return stdout."""
    flags = [module] if module == "-c" else ["-m", module]
    command = [python_for(component), *flags, *args]
    log.info("Running %s", " ".join(command))
    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        capture_output=True,
        text=True,
        check=False,
    )
    for stream in (result.stdout, result.stderr):
        if stream:
            log.info("%s", stream.rstrip())
    result.check_returncode()
    return result.stdout


def last_json(output: str) -> dict[str, Any]:
    """Parse the last top-level JSON object a CLI printed, on one line or indented."""
    lines = output.splitlines()
    for start in range(len(lines) - 1, -1, -1):
        if lines[start].startswith("{"):
            return json.JSONDecoder().raw_decode("\n".join(lines[start:]))[0]
    raise ValueError("the command printed no JSON result")


def landing_uri() -> str:
    return (
        os.environ.get("LANDING_URI")
        or f"s3://{os.environ.get('LAKE_BUCKET', 'credit-lake')}/landing"
    )
