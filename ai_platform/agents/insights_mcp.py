"""insights-mcp: model drift reports and published business metrics."""

import datetime as dt
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from pydantic import BaseModel, ConfigDict, Field

from ai_platform.agents.db import Database
from ai_platform.agents.server import ToolFailure, add_tool, serve
from ai_platform.agents.settings import app_db_conninfo

ModelVersion = Annotated[str, Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")]
Name = Annotated[str, Field(min_length=1, max_length=100, pattern=r"^[a-z0-9_]+$")]
Limit = Annotated[int, Field(strict=True, ge=1, le=500)]

LATEST_WINDOW = """
select window_start, window_end, model_version
from ops.drift_reports
where %(version)s::text is null or model_version = %(version)s
order by window_end desc, created_at desc
limit 1
"""

WINDOW_FEATURES = """
select feature, psi, drifted from (
    select distinct on (feature) feature, psi, drifted
    from ops.drift_reports
    where window_start = %(window_start)s and window_end = %(window_end)s
      and model_version = %(model_version)s
    order by feature, created_at desc
) latest
order by psi desc nulls last, feature
"""

METRIC_ROWS = """
select metric_date, dimension_name, dimension_value, metric_value
from serving.metric_daily
where metric_name = %(metric)s
  and (%(dimension)s::text is null or dimension_name = %(dimension)s)
  and (%(start)s::date is null or metric_date >= %(start)s)
  and (%(end)s::date is null or metric_date <= %(end)s)
order by metric_date desc, dimension_name, dimension_value
limit %(limit)s
"""


class FeatureDrift(BaseModel):
    feature: str
    psi: float | None
    drifted: bool


class DriftResult(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    model_version: str
    window_start: dt.datetime
    window_end: dt.datetime
    drifted_count: int
    features: list[FeatureDrift]


class MetricPoint(BaseModel):
    metric_date: dt.date
    dimension_name: str | None
    dimension_value: str | None
    metric_value: float | None


class MetricResult(BaseModel):
    metric_name: str
    points: list[MetricPoint]
    truncated: bool


def build_server(database: Database) -> MCPServer:
    server = MCPServer("insights-mcp", version="1.0.0")

    def drift_detection(model_version: ModelVersion | None = None) -> DriftResult:
        with database.connection() as conn:
            window = conn.execute(LATEST_WINDOW, {"version": model_version}).fetchone()
            if window is None:
                raise ToolFailure("not_found", "no drift report for that model version")
            rows = conn.execute(WINDOW_FEATURES, window).fetchall()
        return DriftResult(
            **window,
            drifted_count=sum(row["drifted"] for row in rows),
            features=[FeatureDrift(**row) for row in rows],
        )

    def metric_lookup(
        metric_name: Name,
        dimension_name: Name | None = None,
        start_date: dt.date | None = None,
        end_date: dt.date | None = None,
        limit: Limit = 100,
    ) -> MetricResult:
        if start_date and end_date and start_date > end_date:
            raise ToolFailure("invalid_argument", "start_date is after end_date")
        params = {
            "metric": metric_name,
            "dimension": dimension_name,
            "start": start_date,
            "end": end_date,
            "limit": limit + 1,
        }
        with database.connection() as conn:
            rows = conn.execute(METRIC_ROWS, params).fetchall()
            if not rows:
                known = conn.execute(
                    "select distinct metric_name from serving.metric_daily order by 1 limit 50"
                )
                names = [row["metric_name"] for row in known.fetchall()]
                if metric_name not in names:
                    raise ToolFailure("not_found", f"unknown metric; published metrics: {', '.join(names)}")
        return MetricResult(
            metric_name=metric_name,
            points=[MetricPoint(**row) for row in rows[:limit]],
            truncated=len(rows) > limit,
        )

    add_tool(
        server,
        drift_detection,
        "Population stability index per feature from the latest drift report of the scoring model.",
    )
    add_tool(
        server,
        metric_lookup,
        "Daily values of a published business metric, newest first. dimension_name 'all' is the total.",
    )
    return server


def main() -> None:
    database = Database(app_db_conninfo(read_only=True))
    serve(build_server(database), database.ping)


if __name__ == "__main__":
    main()
