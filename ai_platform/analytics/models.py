"""The typed output of each model role. Values are checked again by code; a schema is not a guarantee."""

from typing import Literal

from pydantic import BaseModel, Field

STRATEGIES = ("trend-driver", "segment-profile", "root-cause", "concentration")


class Scope(BaseModel):
    """What the question asks for, in terms of governed metrics."""

    restated: str = Field(description="the question in one sentence, with metric and period made explicit")
    question_type: Literal["why", "who", "how_much", "compare", "monitor"]
    metrics: list[str] = Field(description="metric names from list_metrics, most relevant first")
    dimensions: list[str] = Field(default_factory=list, description="candidate dimension names")
    period: str = Field(default="", description="period asked about, in words")
    open_questions: list[str] = Field(
        default_factory=list, description="only if the metric or period is truly ambiguous"
    )


class Hypothesis(BaseModel):
    id: str = Field(description="H1, H2, ...")
    statement: str = Field(description="testable, and not worded as a cause")
    metric: str
    strategy: Literal["trend-driver", "segment-profile", "root-cause", "concentration"]
    refute_if: str = Field(description="what result would refute it")


class Hypotheses(BaseModel):
    """Testable hypotheses, the cheapest strategy first."""

    hypotheses: list[Hypothesis]


class Filter(BaseModel):
    dimension: str
    op: Literal["in", "not_in"] = "in"
    values: list[str]


class Query(BaseModel):
    """Exactly the arguments of query_metric."""

    metrics: list[str]
    group_by: list[str] = Field(default_factory=list)
    filters: list[Filter] = Field(default_factory=list)
    start_date: str | None = None
    end_date: str | None = None
    limit: int = 1000


class PlannedStep(BaseModel):
    hypotheses: list[str]
    strategy: str
    purpose: str
    query: Query


class Plan(BaseModel):
    """Query steps that test the hypotheses."""

    steps: list[PlannedStep]


class Verdict(BaseModel):
    hypothesis: str
    verdict: Literal["support", "refute", "inconclusive"]
    cells: list[str] = Field(description="result cells as STEP:row.column, for example S02:d1.pct_change")
    note: str = ""


class StepReading(BaseModel):
    """How one step's tables bear on its hypotheses."""

    verdicts: list[Verdict]


class Finding(BaseModel):
    hypothesis: str | None = None
    text: str = Field(description="every number is followed by its cell citation in square brackets")
    confidence: Literal["high", "medium", "low"] = "medium"


class Insight(BaseModel):
    """The answer for the analyst."""

    headline: str
    findings: list[Finding]
    limitations: list[str] = Field(default_factory=list)


class Card(BaseModel):
    step: str
    title: str
    display: Literal["scalar", "line", "bar", "row", "table"]


class DashboardDraft(BaseModel):
    """Charts over existing step results, in reading order."""

    title: str
    cards: list[Card]
