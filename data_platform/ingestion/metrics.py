"""Query the dbt semantic layer with MetricFlow and publish daily values to gold.metric_daily."""

from __future__ import annotations

import csv
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from functools import partial
from pathlib import Path

from data_platform import db

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"


@dataclass(frozen=True)
class Query:
    metrics: tuple[str, ...]
    dimension: str | None = None  # MetricFlow dimension, e.g. application__name_contract_type


_APPLICATION_METRICS = (
    "application_count",
    "default_rate",
    "total_credit_amount",
    "avg_credit_income_ratio",
)
QUERIES = (
    Query(_APPLICATION_METRICS),
    Query(_APPLICATION_METRICS, "application__name_contract_type"),
    Query(_APPLICATION_METRICS, "application__name_income_type"),
    Query(("cumulative_credit_amount", "avg_credit_amount")),
    Query(("late_payment_rate",)),
)


def _tool(name: str) -> str:
    """The dbt/mf executable installed next to this interpreter, else from PATH."""
    local = Path(sys.executable).parent / name
    found = str(local) if local.exists() else shutil.which(name)
    if not found:
        raise RuntimeError(f"{name} is not installed")
    return found


def run_dbt_tool(name: str, *args: str, project: Path = DBT_DIR, **variables: str) -> None:
    env = os.environ | {"DBT_PROFILES_DIR": str(project)} | variables
    result = subprocess.run(
        [_tool(name), *args], cwd=project, env=env, capture_output=True, text=True, check=False
    )
    if result.returncode:
        raise RuntimeError(f"{name} {' '.join(args)} failed:\n{result.stdout}{result.stderr}")


@contextmanager
def project_copy() -> Iterator[tuple[Path, dict[str, str]]]:
    """A freshly parsed private copy of the dbt project, and the variables that point dbt at it.

    MetricFlow reads <project>/target only, so the copy keeps a concurrent dbt run from swapping
    the manifest, and the installed project may be read-only.
    """
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "dbt"
        shutil.copytree(DBT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
        target = {"DBT_TARGET_PATH": str(project / "target"), "DBT_LOG_PATH": str(project / "logs")}
        run_dbt_tool("dbt", "parse", "--quiet", project=project, **target)
        yield project, target


@contextmanager
def parsed_project() -> Iterator[Callable[..., None]]:
    """Yield a function that runs `mf` in a private parsed copy of the dbt project."""
    with project_copy() as (project, target):
        yield partial(run_dbt_tool, "mf", project=project, **target)


def _rows(query: Query, path: Path, mf: Callable[..., None]) -> list[tuple]:
    dimension = query.dimension
    group_by = ["metric_time__day", *([dimension] if dimension else [])]
    mf(
        "query",
        "--metrics", ",".join(query.metrics),
        "--group-by", ",".join(group_by),
        "--csv", str(path),
    )  # fmt: skip
    name = dimension.split("__", 1)[1] if dimension else "all"
    out = []
    with path.open(newline="") as handle:
        for record in csv.DictReader(handle):
            record = {key.lower(): value for key, value in record.items()}
            value = (record[dimension] or "unknown") if dimension else "all"
            day = record["metric_time__day"][:10]
            out += [
                (metric, date.fromisoformat(day), name, value, float(record[metric]))
                for metric in query.metrics
                if record[metric] not in ("", "None")
            ]
    return out


def publish_metrics() -> dict[str, int]:
    """Query every published series and replace gold.metric_daily with the result."""
    rows: list[tuple] = []
    with parsed_project() as mf, tempfile.TemporaryDirectory() as tmp:
        for number, query in enumerate(QUERIES):
            rows += _rows(query, Path(tmp) / f"{number}.csv", mf)

    rows = _replace_metric_daily(rows)
    counts: dict[str, int] = {}
    for row in rows:
        counts[row[0]] = counts.get(row[0], 0) + 1
    return counts


def _replace_metric_daily(rows: list[tuple]) -> list[tuple]:
    """Fill a staging table and swap it in atomically, so readers never see a partial one."""
    client = db.clickhouse()
    db.apply_clickhouse_ddl(client)
    # Cumulative metrics run to the end of the time spine; stop at the last application.
    last = client.query("SELECT max(application_date) FROM gold.fct_applications").result_rows[0][0]
    rows = [row for row in rows if row[1] <= last]
    staging = f"gold._metric_daily_{uuid.uuid4().hex[:12]}"
    client.command(f"CREATE TABLE {staging} AS gold.metric_daily")
    try:
        columns = ["metric_name", "metric_date", "dimension_name", "dimension_value",
                   "metric_value"]  # fmt: skip
        client.insert(staging, rows, column_names=columns)
        client.command(f"EXCHANGE TABLES {staging} AND gold.metric_daily")
    finally:
        client.command(f"DROP TABLE IF EXISTS {staging} SYNC")
    return rows
