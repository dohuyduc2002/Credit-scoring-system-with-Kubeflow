"""Independent validation: each result is compared with a differently shaped query."""

from ai_platform.analytics.settings import Policy
from ai_platform.analytics.stats import last_complete_month, tables


def finding(severity: str, step: str, message: str) -> dict:
    return {"severity": severity, "step": step, "message": f"{step}: {message}"}


def _close(a: float, b: float, tolerance: float) -> bool:
    return abs(a - b) <= tolerance * max(abs(a), abs(b), 1e-9)


def validate_step(step: dict, evidence: dict, catalog: dict, semantic, policy: Policy) -> list[dict]:
    step_id, query, out = step["id"], step["query"], []
    if evidence.get("error"):
        return [finding("critical", step_id, f"the query failed: {evidence['error']}")]
    rows, hidden = evidence["rows"], evidence["suppressed_groups"]
    if not rows:
        return [finding("major", step_id, "the query returned no rows")]
    small = [row for row in rows if row.get("n") is not None and row["n"] < policy.min_group_size]
    if small:
        out.append(
            finding("major", step_id, f"{len(small)} rows cover fewer than {policy.min_group_size} records")
        )
    if hidden:
        out.append(finding("major", step_id, f"{hidden} groups under the reporting minimum were suppressed"))
    if evidence["incomplete_periods"]:
        periods = ", ".join(p[:10] for p in evidence["incomplete_periods"])
        out.append(finding("major", step_id, f"incomplete periods are left out of comparisons: {periods}"))
    compared = [item["current_period"][:7] for item in evidence["derived"] if "current_period" in item]
    newest = last_complete_month(catalog)
    if compared and evidence["grain"] == "month" and not query["end_date"] and max(compared) < newest:
        out.append(
            finding("major", step_id, f"the newest month it can compare is {max(compared)}, not {newest}")
        )
    if not query["group_by"]:
        return out
    total_rows = semantic.query(query | {"group_by": []})["rows"]
    for table in tables(query, catalog):
        if table.cumulative:
            out.append(finding("major", step_id, f"{table.name} is a running total and was not reconciled"))
            continue
        total = total_rows[0].get(table.name) if total_rows else None
        derived = table.total(rows)
        if total is None or derived is None:
            out.append(finding("major", step_id, f"{table.name} could not be reconciled with its total"))
        elif hidden:
            if table.additive and derived > total * (1 + policy.tolerance):
                out.append(finding("critical", step_id, f"groups of {table.name} exceed the total {total}"))
        elif not _close(derived, total, policy.tolerance):
            out.append(
                finding(
                    "critical",
                    step_id,
                    f"groups of {table.name} give {derived:.6g}, the total is {total:.6g}",
                )
            )
    out += _check_contributions(step, evidence, catalog, semantic, policy)
    return out


def _check_contributions(step: dict, evidence: dict, catalog, semantic, policy: Policy) -> list[dict]:
    """The contributions must add up to the change seen by a query grouped by time alone."""
    changes = [item for item in evidence["derived"] if item["kind"] == "total_change"]
    if not changes or evidence["suppressed_groups"]:
        return []
    time_group = [g for g in step["query"]["group_by"] if g.rpartition("__")[2] == evidence["grain"]]
    by_time = semantic.query(step["query"] | {"group_by": time_group})["rows"]
    values = {str(row[evidence["time_column"]])[:10]: row for row in by_time}
    out = []
    for change in changes:
        parts = sum(
            item["delta"]
            for item in evidence["derived"]
            if item["kind"] == "contribution" and item["metric"] == change["metric"]
        )
        before, after = values.get(change["previous_period"]), values.get(change["current_period"])
        metric = change["metric"]
        if before is None or after is None:
            out.append(
                finding("critical", step["id"], f"{metric}: a compared period is missing from the total")
            )
            continue
        expected = after[metric] - before[metric]
        scale = max(abs(after[metric]), abs(before[metric]))
        if abs(parts - expected) > policy.tolerance * max(scale, 1e-9):
            message = f"{metric}: contributions sum to {parts:.6g} but the total changed by {expected:.6g}"
            out.append(finding("critical", step["id"], message))
    return out
