"""Every metric as hand-written ClickHouse SQL, and MetricFlow queries to compare with it."""

from __future__ import annotations

import csv
import tempfile
from collections.abc import Callable
from datetime import date
from pathlib import Path

from data_platform import db

_APPLICATIONS = "gold.fct_applications AS a"
_INSTALLMENTS = "gold.fct_installments AS i INNER JOIN gold.fct_applications AS a ON a.sk_id_curr = i.sk_id_curr"
# metric -> (aggregate, FROM, time column of the metric)
METRICS = {
    "application_count": ("count(a.sk_id_curr)", _APPLICATIONS, "a.application_date"),
    "default_rate": (
        "sum(a.target) / count(a.target)",
        _APPLICATIONS,
        "a.application_date",
    ),
    "total_credit_amount": ("sum(a.amt_credit)", _APPLICATIONS, "a.application_date"),
    "avg_credit_income_ratio": (
        "sum(a.credit_income_ratio) / count(a.credit_income_ratio)",
        _APPLICATIONS,
        "a.application_date",
    ),
    "avg_credit_amount": (
        "sum(a.amt_credit) / count()",
        _APPLICATIONS,
        "a.application_date",
    ),
    "late_payment_rate": (
        "sum(i.is_late) / count(i.is_late)",
        _INSTALLMENTS,
        "i.due_date",
    ),
}
GRAINS = {
    "day": "{}",
    "week": "toMonday({})",
    "month": "toStartOfMonth({})",
    "quarter": "toStartOfQuarter({})",
    "year": "toStartOfYear({})",
}
DIMENSIONS = {
    "application__name_contract_type": "a.name_contract_type",
    "application__name_income_type": "a.name_income_type",
    "application__code_gender": "a.code_gender",
}


def _query(
    run: Callable[..., None], metrics: list[str], *args: str
) -> dict[tuple, list]:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "out.csv"
        run("query", *args, "--csv", str(path))
        with path.open(newline="") as handle:
            records = [
                {k.lower(): v for k, v in r.items()} for r in csv.DictReader(handle)
            ]
    return _keyed(records, metrics)


def mf(
    run, metrics: list[str], group_by: list[str] = (), *options: str
) -> dict[tuple, list]:
    """Run `mf query` and return {group values: metric values}."""
    args = ["--metrics", ",".join(metrics), *options]
    if group_by:
        args += ["--group-by", ",".join(group_by)]
    return _query(run, metrics, *args)


def mf_saved_query(run, name: str, metrics: list[str]) -> dict[tuple, list]:
    return _query(run, metrics, "--saved-query", name)


def _keyed(records: list[dict], metrics: list[str]) -> dict[tuple, list]:
    out = {}
    for record in records:
        key = tuple(
            value[:10] if "time" in column or "date" in column else value or None
            for column, value in record.items()
            if column not in metrics
        )
        assert key not in out, f"duplicate group {key}"
        out[key] = [
            float(record[m]) if record[m] not in ("", "None") else None for m in metrics
        ]
    return out


def _select(sql: str) -> dict[tuple, list]:
    rows = db.clickhouse().query(sql).result_rows
    return {
        tuple(v.isoformat() if isinstance(v, date) else v for v in row[:-1]): [row[-1]]
        for row in rows
    }


def expected(
    metric: str, grain: str | None = None, dimension: str | None = None, where: str = ""
):
    aggregate, source, time = METRICS[metric]
    keys = [GRAINS[grain].format(time)] if grain else []
    keys += [DIMENSIONS[dimension]] if dimension else []
    sql = f"SELECT {', '.join([*keys, aggregate])} FROM {source}"
    if where:
        sql += f" WHERE {where.format(time=time)}"
    if keys:
        sql += f" GROUP BY {', '.join(keys)}"
    return _select(sql)


def expected_cumulative(grain: str | None, where: str = "1") -> dict[tuple, list]:
    """Running credit total on every day up to the last application; a coarser grain reports
    the value on the first day of the period (MetricFlow's default period aggregation)."""
    daily = (
        "SELECT d.date_day AS day, sum(a.amt_credit) AS total FROM gold.dim_date AS d "
        "CROSS JOIN gold.fct_applications AS a WHERE a.application_date <= d.date_day "
        "AND d.date_day <= (SELECT max(application_date) FROM gold.fct_applications) "
        "GROUP BY d.date_day"
    )
    if grain is None:
        return _select("SELECT sum(amt_credit) FROM gold.fct_applications")
    period = GRAINS[grain].format("day")
    return _select(
        f"SELECT {period}, argMin(total, day) FROM ({daily}) WHERE {where} GROUP BY {period}"
    )
