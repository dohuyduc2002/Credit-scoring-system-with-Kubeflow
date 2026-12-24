"""Query the dbt semantic layer with MetricFlow and publish daily values to gold.metric_daily."""

from __future__ import annotations

import csv
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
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


def _rows(query: Query, path: Path, project: Path, target: dict[str, str]) -> list[tuple]:
    dimension = query.dimension
    group_by = ["metric_time__day", *([dimension] if dimension else [])]
    run_dbt_tool(
        "mf", "query",
        "--metrics", ",".join(query.metrics),
        "--group-by", ",".join(group_by),
        "--csv", str(path),
        project=project, **target,
    )  # fmt: skip
    name = dimension.split("__", 1)[1] if dimension else "all"
    out = []
    with path.open(newline="") as handle:
        for record in csv.DictReader(handle):
            record = {key.lower(): value for key, value in record.items()}
            value = (record[dimension] or "unknown") if dimension else "all"
            day = record["metric_time__day"][:10]
            out += [
                (metric, day, name, value, float(record[metric]))
                for metric in query.metrics
                if record[metric] not in ("", "None")
            ]
    return out


def publish_metrics() -> dict[str, int]:
    """Replace the published series of every queried metric in one transaction."""
    rows: list[tuple] = []
    # MetricFlow reads <project>/target only, so work on a private copy of the project: a
    # concurrent dbt run cannot swap the manifest, and the installed project may be read-only.
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "dbt"
        shutil.copytree(DBT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
        target = {"DBT_TARGET_PATH": str(project / "target"), "DBT_LOG_PATH": str(project / "logs")}
        run_dbt_tool("dbt", "parse", "--quiet", project=project, **target)
        for number, query in enumerate(QUERIES):
            rows += _rows(query, Path(tmp) / f"{number}.csv", project, target)

    series = sorted({(row[0], row[2]) for row in rows})
    with db.connect() as conn:
        db.apply_ddl(conn)
        # Cumulative metrics run to the end of the time spine; stop at the last application.
        last = conn.execute("SELECT max(application_date) FROM gold.fct_applications").fetchone()[0]
        rows = [row for row in rows if row[1] <= last.isoformat()]
        with conn.transaction(), conn.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext('publish-metrics'))")
            cursor.executemany(
                "DELETE FROM gold.metric_daily WHERE metric_name = %s AND dimension_name = %s",
                series,
            )
            cursor.executemany(
                "INSERT INTO gold.metric_daily "
                "(metric_name, metric_date, dimension_name, dimension_value, metric_value) "
                "VALUES (%s, %s, %s, %s, %s)",
                rows,
            )
    counts: dict[str, int] = {}
    for row in rows:
        counts[row[0]] = counts.get(row[0], 0) + 1
    return counts
