"""Code's check of a plan against the metric catalogue, before any query runs."""

from datetime import date

from ai_platform.analytics.models import Plan
from ai_platform.analytics.settings import Policy
from ai_platform.analytics.skills import Skill

PROFILE_STEP = "S01"


def metric_map(catalog: dict) -> dict[str, dict]:
    return {metric["name"]: metric for metric in catalog["metrics"]}


def group_options(metric: dict) -> dict[str, str]:
    """Every valid group_by value of a metric, mapped to its kind."""
    options = {}
    for dimension in metric["dimensions"]:
        if dimension["kind"] == "time":
            options |= {f"{dimension['name']}__{grain}": "time" for grain in dimension["grains"]}
        else:
            options[dimension["name"]] = "categorical"
    return options


def missing_roles(skill: Skill, metric: dict) -> list[str]:
    kinds = {dimension["kind"] for dimension in metric["dimensions"]}
    has = {
        "metric": True,
        "time": "time" in kinds,
        "segment": "categorical" in kinds,
        "additive": bool(metric["additive"]),
        "volume": bool(metric["additive"] or metric.get("count_metric")),
    }
    return [role for role in skill.required_roles if not has.get(role, False)]


def check_plan(
    plan: Plan, catalog: dict, hypotheses: list[dict], policy: Policy
) -> tuple[list[dict], list[str]]:
    """The steps as they will run, or the errors to send back to the planner."""
    metrics = metric_map(catalog)
    strategies = {h["id"]: h["strategy"] for h in hypotheses}
    errors, steps = [], []
    if not plan.steps:
        errors.append("the plan has no steps")
    if len(plan.steps) > policy.max_steps - 1:
        errors.append(f"at most {policy.max_steps - 1} steps are allowed, got {len(plan.steps)}")
    for number, step in enumerate(plan.steps, 2):
        step_id, query = f"S{number:02d}", step.query
        where = f"step {number - 1}"
        unknown = [h for h in step.hypotheses if h not in strategies]
        if unknown or not step.hypotheses:
            errors.append(
                f"{where}: hypotheses must name ids from {sorted(strategies)}, got {step.hypotheses}"
            )
        if step.strategy not in strategies.values():
            errors.append(
                f"{where}: strategy {step.strategy!r} is not one of {sorted(set(strategies.values()))}"
            )
        if not 1 <= len(query.metrics) <= 5 or len(set(query.metrics)) != len(query.metrics):
            errors.append(f"{where}: metrics needs 1 to 5 distinct names")
        if bad := [name for name in query.metrics if name not in metrics]:
            errors.append(f"{where}: unknown metrics {bad}; known: {sorted(metrics)}")
            continue
        chosen = [metrics[name] for name in query.metrics]
        if not chosen:
            continue
        options = [group_options(metric) for metric in chosen]
        common = set(options[0]).intersection(*options[1:])
        if len(query.group_by) > 3 or len(set(query.group_by)) != len(query.group_by):
            errors.append(f"{where}: group_by takes at most 3 distinct values")
        if bad := [name for name in query.group_by if name not in common]:
            errors.append(f"{where}: cannot group {query.metrics} by {bad}; allowed: {sorted(common)}")
        if sum(options[0].get(name) == "time" for name in query.group_by) > 1:
            errors.append(f"{where}: group by one time grain only")
        categorical = {name for name, kind in options[0].items() if kind == "categorical"}
        categorical &= common
        for item in query.filters:
            if item.dimension not in categorical:
                errors.append(f"{where}: cannot filter on {item.dimension!r}; allowed: {sorted(categorical)}")
            if not 1 <= len(item.values) <= 50:
                errors.append(f"{where}: a filter needs 1 to 50 values")
        try:
            start, end = (date.fromisoformat(d) if d else None for d in (query.start_date, query.end_date))
            if start and end and start > end:
                errors.append(f"{where}: start_date is after end_date")
            if (start and start > date.fromisoformat(catalog["data_to"][:10])) or (
                end and end < date.fromisoformat(catalog["data_from"][:10])
            ):
                errors.append(
                    f"{where}: no data there; it runs {catalog['data_from']} to {catalog['data_to']}"
                )
        except ValueError:
            errors.append(f"{where}: dates are YYYY-MM-DD")
        if not 1 <= query.limit <= 1000:
            errors.append(f"{where}: limit is 1 to 1000")
        spec = query.model_dump()
        # Group sizes (and weights for rates) come from the count metric.
        if query.group_by:
            for metric in chosen:
                count = metric.get("count_metric")
                if count and count not in spec["metrics"]:
                    if len(spec["metrics"]) == 5:
                        errors.append(f"{where}: leave room for the count metric {count}")
                    else:
                        spec["metrics"].append(count)
        steps.append(
            {
                "id": step_id,
                "hypotheses": step.hypotheses,
                "strategy": step.strategy,
                "purpose": step.purpose,
                "query": spec,
            }
        )
    return steps, errors


def profile_step(catalog: dict, names: list[str]) -> dict:
    """S01: volume per month, which shows coverage, gaps and the last complete month."""
    metrics = metric_map(catalog)
    for name in [*names, *metrics]:
        count = metrics[name].get("count_metric") or (name if metrics[name]["additive"] else None)
        if count in metrics and "metric_time__month" in group_options(metrics[count]):
            query = {
                "metrics": [count],
                "group_by": ["metric_time__month"],
                "filters": [],
                "start_date": None,
                "end_date": None,
                "limit": 1000,
            }
            return {
                "id": PROFILE_STEP,
                "hypotheses": [],
                "strategy": "profiling",
                "purpose": "coverage of the data, row counts, gaps and the last complete month",
                "query": query,
            }
    raise ValueError("no count metric can be grouped by month")
