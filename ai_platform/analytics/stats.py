"""All arithmetic on query results. A model only reads these tables."""

from datetime import date, timedelta

from ai_platform.analytics.plan import metric_map
from ai_platform.analytics.settings import Policy

GRAINS = ("day", "week", "month", "quarter", "year")


def parse_day(value) -> date:
    text = str(value)
    return date.fromisoformat(text[:10] if len(text) >= 10 else f"{text[:7]}-01")


def period_end(start: date, grain: str) -> date:
    if grain == "day":
        return start
    if grain == "week":
        return start + timedelta(days=6)
    months = {"month": 1, "quarter": 3, "year": 12}[grain]
    year, month = divmod(start.month - 1 + months, 12)
    return date(start.year + year, month + 1, 1) - timedelta(days=1)


def complete(period, grain: str, catalog: dict, query: dict) -> bool:
    start = parse_day(period)
    low = max(filter(None, [catalog["data_from"], query.get("start_date")]))
    high = min(filter(None, [catalog["data_to"], query.get("end_date")]))
    return parse_day(low) <= start and period_end(start, grain) <= parse_day(high)


def last_complete_month(catalog: dict) -> str:
    end = parse_day(catalog["data_to"])
    if (end + timedelta(days=1)).day != 1:
        end = end.replace(day=1) - timedelta(days=1)
    return f"{end:%Y-%m}"


def shape(query: dict, columns: list[str]) -> tuple[str | None, str | None, list[str]]:
    """The time column, its grain and the segment columns of a result."""
    time_column = grain = None
    segments = []
    for name, position in zip(query["group_by"], columns, strict=False):
        column = name if name in columns else position
        head, _, tail = name.rpartition("__")
        if tail in GRAINS and head:
            time_column, grain = column, tail
        else:
            segments.append(column)
    return time_column, grain, segments


def _ratio(a: float, b: float) -> float | None:
    return a / b if b else None


def _abs(value: float | None) -> float:
    return abs(value) if value is not None else 0.0


class Table:
    """One metric of a result, with the sizes behind each row."""

    def __init__(self, metric: dict, count: str | None, over_time: bool) -> None:
        self.name, self.additive = metric["name"], metric["additive"]
        self.count = count
        # A running total cannot be summed or averaged across periods.
        self.cumulative = over_time and metric.get("type") == "cumulative"

    def size(self, row: dict) -> float | None:
        return row.get(self.count) if self.count else None

    def total(self, rows: list[dict]) -> float | None:
        """Sum for additive metrics, count-weighted mean otherwise; None when it cannot be derived."""
        if self.cumulative:
            return None
        values = [(row.get(self.name), self.size(row)) for row in rows]
        values = [(v, n) for v, n in values if v is not None]
        if self.additive:
            return sum(v for v, _ in values)
        if any(n is None for _, n in values) or not sum(n for _, n in values):
            return None
        return sum(v * n for v, n in values) / sum(n for _, n in values)


def tables(query: dict, catalog: dict) -> list[Table]:
    metrics = metric_map(catalog)
    counts = {metric.get("count_metric") for metric in catalog["metrics"]}
    over_time = any(name.rpartition("__")[2] in GRAINS for name in query["group_by"])
    result = []
    for name in query["metrics"]:
        metric = metrics[name]
        count = metric.get("count_metric")
        if count not in query["metrics"]:
            # A record count is the size of its own groups.
            count = name if name in counts else None
        result.append(Table(metric, count, over_time))
    return result


def _change(table: Table, before: dict, after: dict, **labels) -> dict:
    previous, current = before.get(table.name), after.get(table.name)
    delta = current - previous if previous is not None and current is not None else None
    pct = _ratio(delta, previous) if delta is not None else None
    sizes = [table.size(before), table.size(after)]
    return labels | {
        "metric": table.name,
        "previous": previous,
        "current": current,
        "delta": delta,
        "pct_change": pct,
        "effect": _abs(pct),
        "n": None if None in sizes else min(sizes),
    }


def _contributions(table: Table, before: list[dict], after: list[dict], segments, **labels) -> list[dict]:
    """How each segment adds up to the total change; rates split into mix and rate effects."""
    total0, total1 = table.total(before), table.total(after)
    if total0 is None or total1 is None:
        return []
    index = [{tuple(row[c] for c in segments): row for row in rows} for rows in (before, after)]
    volume = [sum(table.size(row) or 0 for row in rows) for rows in (before, after)]
    delta, out = total1 - total0, []
    for key in dict.fromkeys([*index[1], *index[0]]):
        old, new = index[0].get(key, {}), index[1].get(key, {})
        item = labels | {"kind": "contribution", "metric": table.name, "segment": " | ".join(map(str, key))}
        item |= {"previous": old.get(table.name), "current": new.get(table.name)}
        sizes = [table.size(row) for row in (old, new) if row]
        item["n"] = None if None in sizes else min(sizes)
        if table.additive:
            part = (new.get(table.name) or 0) - (old.get(table.name) or 0)
        else:
            w0 = (table.size(old) or 0) / volume[0] if old else 0
            w1 = (table.size(new) or 0) / volume[1] if new else 0
            r0 = old[table.name] if old.get(table.name) is not None else total0
            r1 = new[table.name] if new.get(table.name) is not None else r0
            item["mix_effect"] = (w1 - w0) * (r0 - total0)
            item["rate_effect"] = w1 * (r1 - r0)
            part = item["mix_effect"] + item["rate_effect"]
        item |= {"delta": part, "share_of_change": _ratio(part, delta), "effect": _abs(_ratio(part, total0))}
        out.append(item)
    out.sort(key=lambda item: -abs(item["delta"]))
    sizes = [sum(table.size(row) or 0 for row in rows) if table.count else None for rows in (before, after)]
    total = labels | {"kind": "total_change", "metric": table.name, "previous": total0, "current": total1}
    total |= {"delta": delta, "pct_change": _ratio(delta, total0), "effect": _abs(_ratio(delta, total0))}
    total["n"] = None if None in sizes else min(sizes)
    return [total, *out]


def _segments(table: Table, rows: list[dict], segments: list[str], policy: Policy) -> list[dict]:
    overall = table.total(rows)
    present = [row for row in rows if row.get(table.name) is not None]
    out = []
    for row in present:
        value = row[table.name]
        item = {"kind": "segment", "metric": table.name, "segment": " | ".join(str(row[c]) for c in segments)}
        item |= {"value": value, "overall": overall, "n": table.size(row)}
        if table.additive:
            item["share"] = _ratio(value, overall)
            # Gap to an equal split.
            item["effect"] = _abs(_ratio(value - overall / len(present), overall / len(present)))
        elif overall is not None:
            item["gap"] = value - overall
            item["effect"] = _abs(_ratio(value - overall, overall))
        out.append(item)
    if table.additive and overall and len(present) > 1:
        top = sorted((row[table.name] for row in present), reverse=True)[: policy.top_n]
        sizes = [table.size(row) for row in present]
        share = sum(top) / overall
        out.append(
            {
                "kind": "concentration",
                "metric": table.name,
                "top_n": len(top),
                "groups": len(present),
                "top_share": share,
                "effect": max(share - len(top) / len(present), 0),
                "n": None if None in sizes else sum(sizes),
            }
        )
    return out


def statistics(query: dict, result: dict, catalog: dict, policy: Policy) -> dict:
    """The evidence of one step: rows r1.. as returned, and derived rows d1.. computed from them."""
    time_column, grain, segments = shape(query, result["columns"])
    rows = [{"id": f"r{number}"} | row for number, row in enumerate(result["rows"], 1)]
    for table in tables(query, catalog):
        for row in rows:
            # The smallest group behind any metric of the row.
            if (size := table.size(row)) is not None:
                row["n"] = min(size, row.get("n", size))
    derived, periods, incomplete = [], [], []
    if time_column:
        everything = sorted({str(row[time_column]) for row in rows})
        periods = [p for p in everything if complete(p, grain, catalog, query)]
        incomplete = [p for p in everything if p not in periods]
    for table in tables(query, catalog):
        if time_column and len(periods) >= 2:
            for kind, first in (("change", periods[-2]), ("first_to_last", periods[0])):
                before = [row for row in rows if str(row[time_column]) == first]
                after = [row for row in rows if str(row[time_column]) == periods[-1]]
                labels = {"previous_period": first[:10], "current_period": periods[-1][:10]}
                if segments and kind == "change":
                    derived += _contributions(table, before, after, segments, **labels)
                elif not segments:
                    derived.append({"kind": kind} | _change(table, before[0], after[0], **labels))
        elif segments and not time_column:
            derived += _segments(table, rows, segments, policy)
    return {
        "columns": result["columns"],
        "rows": rows,
        "derived": [{"id": f"d{number}"} | item for number, item in enumerate(derived, 1)],
        "sql": result["sql"],
        "ran_at": result["ran_at"],
        "suppressed_groups": result.get("suppressed_groups", 0),
        "time_column": time_column,
        "grain": grain,
        "segment_columns": segments,
        "incomplete_periods": incomplete,
    }


def profile(evidence: dict, metric: str) -> list[dict]:
    """Coverage, row count, gaps and last complete month of the S01 result."""
    column = evidence["time_column"]
    months = sorted(str(row[column])[:7] for row in evidence["rows"])
    if not months:
        return []
    have, gaps, cursor = set(months), [], parse_day(months[0])
    while f"{cursor:%Y-%m}" <= months[-1]:
        if f"{cursor:%Y-%m}" not in have:
            gaps.append(f"{cursor:%Y-%m}")
        cursor = period_end(cursor, "month") + timedelta(days=1)
    full = [
        str(p)[:7]
        for p in (row[column] for row in evidence["rows"])
        if str(p) not in evidence["incomplete_periods"]
    ]
    total = sum(row[metric] or 0 for row in evidence["rows"])
    return [
        {
            "id": "d1",
            "kind": "profile",
            "first_month": months[0],
            "last_month": months[-1],
            "last_complete_month": max(full, default=None),
            "months": len(months),
            "missing_months": gaps,
            "rows_total": total,
            "n": total,
        }
    ]
