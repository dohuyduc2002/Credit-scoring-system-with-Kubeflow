"""Turn a validated request into one ClickHouse SELECT with MetricFlow, run it, suppress.

MetricFlow is used in process: compiling takes milliseconds, against seconds for each `mf`
call. It only compiles; this module runs the SQL, so the SQL returned is the SQL that ran.
"""

from __future__ import annotations

import datetime as dt
import math
import os
import re
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from ai_platform.agents.server import ToolFailure
from clickhouse_connect.driver.exceptions import DatabaseError
from dbt_metricflow.cli.cli_configuration import CLIConfiguration
from metricflow.engine.metricflow_engine import MetricFlowQueryRequest

from data_platform import db
from data_platform.semantic.catalog import GRAINS, HIDDEN_DIMENSIONS, TIME, Metric, read_metrics
from data_platform.semantic.suppression import MIN_GROUP, suppressed

MAX_LIMIT = 1000
MAX_VALUES = 100
CACHE_SECONDS = 30
CACHE_ENTRIES = 256
SETTINGS = "SETTINGS join_use_nulls = 1, enable_extended_results_for_datetime_functions = 1"
# Changes whenever a gold table is rebuilt or appended to.
FRESHNESS = (
    "SELECT sum(cityHash64(table, name, hash_of_all_files)) FROM system.parts "
    "WHERE database = 'gold' AND active"
)
DATA_RANGE = (
    "SELECT least(min(application_date), (SELECT min(due_date) FROM gold.fct_installments)), "
    "max(application_date) FROM gold.fct_applications"
)


@dataclass(frozen=True)
class Filter:
    dimension: str
    op: str
    values: tuple[str, ...]


def literal(value: str) -> str:
    """A ClickHouse string literal. Everything but letters, digits, space and _ is written as
    \\xHH bytes, so a value can neither end the string nor form Jinja or Metabase template tags."""
    escaped = (
        char
        if char.isascii() and (char.isalnum() or char in " _")
        else "".join(f"\\x{byte:02X}" for byte in char.encode(errors="replace"))
        for char in value
    )
    return f"'{''.join(escaped)}'"


def _sql_value(value) -> str:
    return f"toDate32('{value.isoformat()}')" if isinstance(value, dt.date) else literal(str(value))


def _plain(value):
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    return value


def _invalid(what: str, name: str, valid) -> ToolFailure:
    return ToolFailure(
        "invalid_argument", f"unknown {what} {name[:80]!r}; valid: {', '.join(sorted(valid))}"
    )


class SemanticLayer:
    def __init__(self, project: Path, timeout: float | None = None) -> None:
        """`project` is a parsed dbt project (metrics.project_copy)."""
        self.project = project
        self.timeout = timeout or float(os.environ.get("SEMANTIC_QUERY_TIMEOUT_SECONDS", "30"))
        self.metrics = read_metrics(project / "target" / "manifest.json")
        # MetricFlow numbers its plan nodes from global counters: one compilation at a time.
        self._lock = threading.RLock()
        self._engine = None
        self._client = None
        self._dimensions: dict[str, tuple[str, ...]] = {}
        self._cache: dict[tuple, tuple[float, dict]] = {}

    @property
    def client(self):
        with self._lock:
            if self._client is None:
                self._client = db.clickhouse()
            return self._client

    @property
    def engine(self):
        with self._lock:
            if self._engine is None:
                config = CLIConfiguration()
                config.setup(
                    dbt_profiles_path=self.project,
                    dbt_project_path=self.project,
                    configure_file_logging=False,
                )
                self._engine = config.mf
            return self._engine

    def ready(self) -> None:
        if not self.client.command("EXISTS TABLE gold.fct_applications"):
            raise RuntimeError("gold.fct_applications does not exist")
        _ = self.engine

    def dimensions(self, metric: str) -> tuple[str, ...]:
        """The categorical dimensions of a metric that may be grouped and filtered on."""
        with self._lock:
            if metric not in self._dimensions:
                found = self.engine.simple_dimensions_for_metrics([metric])
                self._dimensions[metric] = tuple(
                    sorted(
                        d.dunder_name
                        for d in found
                        if d.type.name == "CATEGORICAL"
                        and d.dunder_name.split("__")[-1] not in HIDDEN_DIMENSIONS
                    )
                )
            return self._dimensions[metric]

    def data_range(self) -> tuple[dt.date, dt.date]:
        return tuple(self.client.query(DATA_RANGE).result_rows[0])

    def lineage(self, name: str) -> Metric:
        if name not in self.metrics:
            raise _invalid("metric", name, self.metrics)
        return self.metrics[name]

    def _validate(self, metrics, group_by, filters, start, end, limit) -> None:
        if not 1 <= len(metrics) <= 5 or len(set(metrics)) != len(metrics):
            raise ToolFailure("invalid_argument", "metrics takes 1 to 5 distinct names")
        for name in metrics:
            self.lineage(name)
        if len(group_by) > 3 or len(set(group_by)) != len(group_by):
            raise ToolFailure("invalid_argument", "group_by takes at most 3 distinct names")
        common = set(self.dimensions(metrics[0])).intersection(
            *(self.dimensions(name) for name in metrics[1:])
        )
        times = {f"{TIME}__{grain}" for grain in GRAINS}
        for name in group_by:
            if name not in common | times:
                raise _invalid("dimension or grain", name, common | times)
        if len(times.intersection(group_by)) > 1:
            raise ToolFailure("invalid_argument", "group_by takes one time grain")
        if len(filters) > 10:
            raise ToolFailure("invalid_argument", "at most 10 filters")
        for item in filters:
            if item.dimension not in common:
                raise _invalid("filter dimension", item.dimension, common)
            if item.op not in ("in", "not_in"):
                raise _invalid("filter op", item.op, ("in", "not_in"))
            if not 1 <= len(item.values) <= MAX_VALUES or any(len(v) > 200 for v in item.values):
                raise ToolFailure(
                    "invalid_argument", f"a filter takes 1 to {MAX_VALUES} values of 200 characters"
                )
        if start and end and start > end:
            raise ToolFailure("invalid_argument", "start_date is after end_date")
        if not 1 <= limit <= MAX_LIMIT:
            raise ToolFailure("invalid_argument", f"limit must be between 1 and {MAX_LIMIT}")

    def _run(self, sql: str, **settings):
        try:
            return self.client.query(sql, settings={"max_execution_time": self.timeout} | settings)
        except DatabaseError as error:
            if re.search(r"TIMEOUT_EXCEEDED|code: 159\b", str(error)):
                message = f"the query took longer than {self.timeout:g}s"
                raise ToolFailure("timeout", message) from None
            raise

    def query(
        self,
        metrics: list[str],
        group_by: list[str],
        filters: list[Filter],
        start: dt.date | None,
        end: dt.date | None,
        limit: int,
    ) -> dict:
        self._validate(metrics, group_by, filters, start, end, limit)
        fresh = self.client.command(FRESHNESS)
        key = (fresh, *metrics, "|", *group_by, "|", *filters, start, end, limit)
        cached = self._cache.get(key)
        if cached and time.monotonic() - cached[0] < CACHE_SECONDS:
            return cached[1]
        result = self._query(metrics, group_by, filters, start, end, limit)
        with self._lock:
            if len(self._cache) >= CACHE_ENTRIES:
                self._cache.clear()
            self._cache[key] = (time.monotonic(), result)
        return result

    def _query(self, metrics, group_by, filters, start, end, limit) -> dict:
        grouped_time = next((g for g in group_by if g.startswith(f"{TIME}__")), None)
        counts = list(dict.fromkeys(self.metrics[m].count_metric for m in metrics))
        wanted = list(dict.fromkeys([*metrics, *counts]))
        running = [c for c in counts if self.metrics[c].type == "cumulative"]
        # MetricFlow 0.16 compiles a running total without a time grain wrongly once dates
        # bound it (it sums the join with the time spine). Over one period it is by definition
        # the total of its input up to end_date, so ask for that.
        source = {name: name for name in wanted}
        if not grouped_time:
            cumulative = [m for m in wanted if self.metrics[m].type == "cumulative"]
            if cumulative and start:
                raise ToolFailure(
                    "invalid_argument",
                    "a cumulative metric takes start_date only when grouped by metric_time",
                )
            source |= {name: self.metrics[name].input_metric for name in cumulative}

        where = []
        for item in filters:
            column = f"{{{{ Dimension('{item.dimension}') }}}}"
            values = ", ".join(map(literal, item.values))
            where.append(
                f"{column} IN ({values})"
                if item.op == "in"
                else f"({column} IS NULL OR {column} NOT IN ({values}))"
            )
        bounds = {}
        if grouped_time and any(self.metrics[m].type == "cumulative" for m in wanted):
            # A date filter would cut the history a running total adds up; MetricFlow's time
            # constraint does not, but widens the range to whole periods.
            last = self.data_range()[1]
            until = min(end or last, last)
            until = max(until, start) if start else until
            midnight = dt.datetime.min.time()
            bounds["time_constraint_end"] = dt.datetime.combine(until, midnight)
            if start:
                bounds["time_constraint_start"] = dt.datetime.combine(start, midnight)
        else:
            day = f"{{{{ TimeDimension('{TIME}', 'day') }}}}"
            where += [f"{day} >= '{start.isoformat()}'"] if start else []
            where += [f"{day} <= '{end.isoformat()}'"] if end else []

        with self._lock:
            request = MetricFlowQueryRequest.create(
                metric_names=list(dict.fromkeys(source.values())),
                group_by_names=group_by or None,
                where_constraints=where or None,
                **bounds,
            )
            compiled = self.engine.explain(request).sql_statement.sql
        compiled = re.sub(r"\s*SETTINGS join_use_nulls = 1\s*$", "", compiled.strip())

        def select(names: list[str], conditions: list[str]) -> str:
            columns = [f"`{g}`" for g in group_by]
            columns += [
                f"`{source[n]}` AS `{n}`" if source[n] != n else f"`{n}`" for n in names
            ]
            sql = f"SELECT {', '.join(columns)}\nFROM (\n{compiled}\n) AS result"
            if conditions:
                sql += "\nWHERE " + "\n  AND ".join(conditions)
            if group_by:
                sql += "\nORDER BY " + ", ".join(f"`{g}`" for g in group_by)
            return sql

        answer = self._run(f"{select(wanted, [])}\nLIMIT {limit + 1}\n{SETTINGS}")
        if len(answer.result_rows) > limit:
            raise ToolFailure(
                "limit_exceeded",
                f"more than {limit} rows; filter, shorten the dates or use a coarser group_by",
            )
        names = [*group_by, *wanted]
        rows = [dict(zip(names, map(_plain, row), strict=True)) for row in answer.result_rows]
        hidden = suppressed(rows, group_by, counts, running, grouped_time)

        # The returned SQL suppresses by itself: the minimum applies to whatever data it reads
        # later, and the groups removed for the other rules are excluded by name.
        conditions = [f"ifNull(`{source[c]}` = 0 OR `{source[c]}` >= {MIN_GROUP}, 1)" for c in counts]
        for index in sorted(hidden):
            if all(rows[index][c] is None or not 0 < rows[index][c] < MIN_GROUP for c in counts):
                same = [
                    f"`{g}` IS NULL"
                    if rows[index][g] is None
                    else f"ifNull(`{g}` = {_sql_value(rows[index][g])}, 0)"
                    for g in group_by
                ]
                conditions.append(f"NOT ({' AND '.join(same) or '1'})")

        columns = [*group_by, *metrics]
        shown = [
            {c: row[c] for c in columns} for i, row in enumerate(rows) if i not in hidden
        ]
        return {
            "columns": columns,
            "rows": shown,
            "row_count": len(shown),
            "sql": f"{select(metrics, conditions)}\n{SETTINGS}",
            "ran_at": dt.datetime.now(dt.UTC),
            "suppressed_groups": len(hidden),
        }
