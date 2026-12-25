"""semantic-mcp: governed metrics over the warehouse, aggregates only, and search over the text that
explains them (policies, metric definitions, table caveats).

``python -m data_platform.semantic.server``. Environment: MCP_AUTH_TOKEN, CLICKHOUSE_HOST/PORT/
USER/PASSWORD, PORT (8080), SEMANTIC_QUERY_TIMEOUT_SECONDS (30), EMBEDDING_MODEL
(local-hashing-v2, as the dbt build), SEARCH_CONTEXT_MIN_SCORE.
"""

from __future__ import annotations

import datetime as dt
from typing import Literal

from ai_platform.agents.server import add_tool, serve
from mcp.server.mcpserver import MCPServer
from pydantic import BaseModel, Field

from data_platform.ingestion.metrics import project_copy
from data_platform.semantic.catalog import GRAINS, TIME
from data_platform.semantic.layer import MAX_LIMIT, Filter, SemanticLayer
from data_platform.semantic.search import ContextSearch


class Dimension(BaseModel):
    name: str
    kind: Literal["time", "categorical"]
    grains: list[str]


class MetricInfo(BaseModel):
    name: str
    label: str
    description: str
    type: str
    additive: bool
    count_metric: str
    dimensions: list[Dimension]


class MetricList(BaseModel):
    metrics: list[MetricInfo]
    data_from: dt.date
    data_to: dt.date


class FilterInput(BaseModel):
    dimension: str
    op: str = Field(description="in or not_in")
    values: list[str]


class QueryResult(BaseModel):
    columns: list[str]
    rows: list[dict[str, str | int | float | None]]
    row_count: int
    sql: str
    ran_at: dt.datetime
    suppressed_groups: int


class Lineage(BaseModel):
    model: str
    upstream: list[str]
    owner: str
    description: str


class Passage(BaseModel):
    id: str
    source_type: Literal["policy", "metric", "model"]
    title: str
    text: str
    citation_url: str | None
    score: float


class SearchResult(BaseModel):
    embedding_model: str
    passages: list[Passage]


def build_server(layer: SemanticLayer, context: ContextSearch) -> MCPServer:
    server = MCPServer("semantic-mcp", version="1.0.0")

    def list_metrics() -> MetricList:
        data_from, data_to = layer.data_range()
        time = Dimension(name=TIME, kind="time", grains=list(GRAINS))
        metrics = [
            MetricInfo(
                name=m.name,
                label=m.label,
                description=m.description,
                type=m.type,
                additive=m.additive,
                count_metric=m.count_metric,
                dimensions=[time]
                + [
                    Dimension(name=d, kind="categorical", grains=[])
                    for d in layer.dimensions(m.name)
                ],
            )
            for _, m in sorted(layer.metrics.items())
        ]
        return MetricList(metrics=metrics, data_from=data_from, data_to=data_to)

    def query_metric(
        metrics: list[str],
        group_by: list[str] | None = None,
        filters: list[FilterInput] | None = None,
        start_date: dt.date | None = None,
        end_date: dt.date | None = None,
        limit: int = MAX_LIMIT,
    ) -> QueryResult:
        result = layer.query(
            metrics,
            group_by or [],
            [Filter(f.dimension, f.op, tuple(f.values)) for f in filters or []],
            start_date,
            end_date,
            limit,
        )
        # Dates travel as ISO strings.
        rows = [
            {k: v.isoformat() if isinstance(v, dt.date) else v for k, v in row.items()}
            for row in result["rows"]
        ]
        return QueryResult(**result | {"rows": rows})

    def metric_lineage(metric: str) -> Lineage:
        found = layer.lineage(metric)
        return Lineage(
            model=found.model,
            upstream=list(found.upstream),
            owner=found.owner,
            description=found.description,
        )

    def search_context(
        question: str,
        source_types: list[Literal["policy", "metric", "model"]] | None = None,
        limit: int = 5,
    ) -> SearchResult:
        return SearchResult(**context.search(question, source_types, limit))

    add_tool(
        server,
        search_context,
        "Passages of credit policies, metric definitions and table caveats that match a question "
        "(3 to 500 characters, at most 8), best first. Text only, never data.",
    )
    add_tool(
        server,
        list_metrics,
        "The governed metrics, the dimensions each can be grouped by, and the dates covered.",
    )
    add_tool(
        server,
        query_metric,
        "Aggregate metrics, optionally grouped (metric_time__month, ...) and filtered by dimension "
        "values. Groups under 5 records are suppressed.",
    )
    add_tool(
        server,
        metric_lineage,
        "The dbt model behind a metric, the models it is built from, and its owner.",
    )
    return server


def main() -> None:
    with project_copy() as (project, _):
        layer = SemanticLayer(project)
        serve(build_server(layer, ContextSearch(project)), layer.ready)


if __name__ == "__main__":
    main()
