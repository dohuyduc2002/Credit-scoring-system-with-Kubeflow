"""What the parsed dbt manifest says about the metrics: the only names a caller may use."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

HIDDEN_DIMENSIONS = frozenset({"code_gender"})
GRAINS = ("day", "week", "month", "quarter", "year")
TIME = "metric_time"


@dataclass(frozen=True)
class Metric:
    name: str
    label: str
    description: str
    type: str
    additive: bool
    count_metric: str
    input_metric: str | None  # of a cumulative metric
    model: str
    upstream: tuple[str, ...]
    owner: str


def read_metrics(manifest_path: Path) -> dict[str, Metric]:
    """A metric is offered only if the records behind it can be counted, so that small groups
    can be suppressed: a count metric counts itself, every other one names its count in meta."""
    manifest = json.loads(manifest_path.read_text())
    nodes = manifest["nodes"] | manifest["sources"]
    by_name = {m["name"]: m for m in manifest["metrics"].values()}

    def model_of(unique_id: str) -> str:
        parents = manifest["parent_map"][unique_id]
        found = [p for p in parents if p.startswith("model.")]
        return found[0] if found else model_of(parents[0])

    def upstream(unique_id: str) -> set[str]:
        parents = manifest["parent_map"].get(unique_id, [])
        return {p for p in parents if p.startswith("model.")}.union(*map(upstream, parents))

    metrics = {}
    for unique_id, raw in manifest["metrics"].items():
        aggregation = (raw["type_params"].get("metric_aggregation_params") or {}).get("agg")
        meta = raw["config"].get("meta") or {}
        count = meta.get("count_metric") or (raw["name"] if aggregation == "count" else None)
        if count not in by_name:
            continue
        model = model_of(unique_id)
        cumulative = raw["type_params"].get("cumulative_type_params") or {}
        metrics[raw["name"]] = Metric(
            name=raw["name"],
            label=raw["label"],
            description=raw["description"],
            type=raw["type"],
            additive=raw["type"] == "simple" and aggregation in ("count", "sum"),
            count_metric=count,
            input_metric=(cumulative.get("metric") or {}).get("name"),
            model=nodes[model]["name"],
            upstream=tuple(sorted(nodes[n]["name"] for n in upstream(model))),
            owner=(nodes[model]["config"].get("meta") or {}).get("owner", "unknown"),
        )
    return metrics
