"""semantic-mcp on the built warehouse: values against hand-written SQL, suppression, hostile
filter values, errors and the MCP protocol over HTTP."""

import asyncio
import datetime as dt
import json
import socket
import threading
import time
from collections.abc import Iterator

import httpx2
import pytest
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from ai_platform.agents.server import ToolFailure, build_app
from data_platform import db
from data_platform.ingestion.metrics import project_copy
from data_platform.semantic.layer import Filter, SemanticLayer, literal
from data_platform.semantic.search import ContextSearch
from data_platform.semantic.server import build_server
from data_platform.semantic.suppression import suppressed
from tests.data_platform.metric_oracle import METRICS, expected, expected_cumulative

CONTRACT = "application__name_contract_type"
INCOME = "application__name_income_type"
MONTH = "metric_time__month"
TOKEN = "test-token-0123456789"
HOSTILE = (
    "Cash loans'",
    "x' OR '1'='1",
    "\\' OR 1=1 --",
    "a\\",
    "{{ 7 * 7 }}",
    "{% for x in range(3) %}{% endfor %}",
    "{# comment #}",
    "/* comment */ ; DROP TABLE gold.fct_applications",
    "[[AND 1=1]]",
    "%(x)s {name:String} $$",
    "Zürich \u4e2d \x00\n",
)


@pytest.fixture(scope="module")
def layer(warehouse) -> Iterator[SemanticLayer]:
    with project_copy() as (project, _):
        yield SemanticLayer(project)


def ask(layer, metrics, group_by=(), filters=(), start=None, end=None, limit=1000) -> dict:
    result = layer.query(list(metrics), list(group_by), list(filters), start, end, limit)
    # The returned SQL is one statement that gives the returned rows by itself.
    again = db.clickhouse().query(result["sql"])
    if again.result_rows:  # the client has no column names for an empty result
        assert list(again.column_names) == result["columns"]

    def key(row):
        return tuple(str(v) for v in row)

    got = sorted((tuple(row.values()) for row in result["rows"]), key=key)
    assert len(again.result_rows) == result["row_count"] == len(got)
    for left, right in zip(sorted(again.result_rows, key=key), got, strict=True):
        assert list(left) == [pytest.approx(v) if isinstance(v, float) else v for v in right]
    return result


def values(result: dict, metric: str) -> dict[tuple, float]:
    """Keyed like the oracle: the time value first, dates as ISO strings."""
    groups = sorted(
        (c for c in result["columns"] if "__" in c),
        key=lambda c: not c.startswith("metric_time"),
    )
    return {
        tuple(str(row[g]) for g in groups): row[metric]
        for row in result["rows"]
    }


def sql_rows(sql: str) -> list[tuple]:
    return db.clickhouse().query(sql).result_rows


def assert_matches(got: dict, want: dict) -> None:
    assert got and set(got) <= set(want), set(got) - set(want)
    for key, value in got.items():
        if want[key][0] is None:
            assert value is None
        else:
            assert value == pytest.approx(want[key][0], rel=1e-9), key


@pytest.mark.parametrize("metric", METRICS)
@pytest.mark.parametrize("group_by", [(), (CONTRACT,), ("metric_time__quarter",)])
def test_values_match_hand_written_sql(layer, metric, group_by):
    grain = "quarter" if group_by == ("metric_time__quarter",) else None
    dimension = CONTRACT if group_by == (CONTRACT,) else None
    result = ask(layer, [metric], group_by)
    assert_matches(values(result, metric), expected(metric, grain, dimension))


def test_count_metrics_count_the_records_behind_the_averages(layer):
    metrics = ["labelled_application_count", "credit_income_ratio_count", "installment_count"]
    [row] = ask(layer, metrics)["rows"]
    [want] = sql_rows(
        "SELECT count(target), count(credit_income_ratio), "
        "(SELECT count(is_late) FROM gold.fct_installments) FROM gold.fct_applications"
    )
    assert tuple(row[m] for m in metrics) == want


def test_filters_and_dates_are_exact(layer):
    start, end = dt.date(2024, 1, 10), dt.date(2024, 11, 20)
    where = (
        f"a.application_date BETWEEN '{start}' AND '{end}' "
        "AND a.name_contract_type = 'Cash loans'"
    )
    cash = [Filter(CONTRACT, "in", ("Cash loans",))]
    result = ask(layer, ["total_credit_amount"], [MONTH], cash, start, end)
    assert_matches(values(result, "total_credit_amount"),
                   expected("total_credit_amount", "month", where=where))  # fmt: skip
    others = [Filter(CONTRACT, "not_in", ("Revolving loans",))]
    [row] = ask(layer, ["application_count"], filters=others)["rows"]
    [[want]] = sql_rows(
        "SELECT countIf(ifNull(name_contract_type != 'Revolving loans', 1)) "
        "FROM gold.fct_applications"
    )
    assert row["application_count"] == want


def test_cumulative_metric(layer):
    result = ask(layer, ["cumulative_credit_amount"], [MONTH])
    assert_matches(values(result, "cumulative_credit_amount"), expected_cumulative("month"))
    [[last]] = sql_rows("SELECT max(application_date) FROM gold.fct_applications")
    assert max(row[MONTH] for row in result["rows"]) <= last
    # A start date keeps the history before it in the running total.
    later = ask(layer, ["cumulative_credit_amount"], [MONTH], start=dt.date(2024, 3, 5))
    assert later["rows"][0][MONTH] == dt.date(2024, 3, 1)
    assert_matches(values(later, "cumulative_credit_amount"), expected_cumulative("month"))
    # Without a time grain: the total up to end_date, also beside its own input metric.
    end = dt.date(2024, 3, 7)
    pair = ["cumulative_credit_amount", "total_credit_amount"]
    result = ask(layer, pair, [CONTRACT], end=end)
    want = dict(sql_rows(
        "SELECT name_contract_type, sum(amt_credit) FROM gold.fct_applications "
        f"WHERE application_date <= '{end}' GROUP BY 1"
    ))  # fmt: skip
    for row in result["rows"]:
        assert row[pair[0]] == row[pair[1]] == pytest.approx(want[row[CONTRACT]])
    with pytest.raises(ToolFailure, match="start_date"):
        layer.query(pair[:1], [], [], end, None, 10)


@pytest.mark.parametrize(
    "group_by", [(INCOME,), (MONTH,), (MONTH, INCOME), (MONTH, INCOME, CONTRACT)]
)
def test_small_groups_are_suppressed_and_not_derivable(layer, group_by):
    columns = {MONTH: "toStartOfMonth(application_date)", INCOME: "name_income_type",
               CONTRACT: "name_contract_type"}  # fmt: skip
    select = ", ".join(columns[g] for g in group_by)
    true = {
        row[:-1]: row[-1]
        for row in sql_rows(f"SELECT {select}, count() FROM gold.fct_applications GROUP BY {select}")
    }
    result = ask(layer, ["application_count"], group_by)
    shown = {tuple(row[g] for g in group_by) for row in result["rows"]}
    assert all(true[key] >= 5 for key in shown)
    assert result["suppressed_groups"] == len(true) - len(shown)
    for axis in range(len(group_by)):
        partitions: dict[tuple, list[int]] = {}
        for key, count in true.items():
            if key not in shown:
                partitions.setdefault(key[:axis] + key[axis + 1 :], []).append(count)
        visible = {key[:axis] + key[axis + 1 :] for key in shown}
        for partition, hidden in partitions.items():
            # Where nothing of a partition is shown, there is no total to subtract from.
            if partition in visible:
                assert len(hidden) > 1 and sum(hidden) >= 5


def test_a_small_total_is_suppressed(layer):
    [[day]] = sql_rows(
        "SELECT application_date FROM gold.fct_applications GROUP BY 1 "
        "HAVING count() < 5 ORDER BY 1 LIMIT 1"
    )
    result = ask(layer, ["application_count"], start=day, end=day)
    assert result["rows"] == [] and result["suppressed_groups"] == 1


def test_suppression_rules():
    def rows(*counts, key="g"):
        return [{key: number, "n": n} for number, n in enumerate(counts)]

    assert suppressed(rows(9, 9, 5), ["g"], ["n"], [], None) == set()
    # One small group could be had from the total: the next smallest goes with it.
    assert suppressed(rows(2, 9, 7), ["g"], ["n"], [], None) == {0, 2}
    # Two groups of one record are still only two records.
    assert suppressed(rows(1, 1, 8, 9), ["g"], ["n"], [], None) == {0, 1, 2}
    assert suppressed(rows(3, 4, 8), ["g"], ["n"], [], None) == {0, 1}
    # A running total: periods that add 1 to 4 records to the one shown before are dropped.
    series = rows(6, 8, 10, 11, 20, key="t")
    assert suppressed(series, ["t"], ["n"], ["n"], "t") == {1, 2}


@pytest.mark.parametrize("value", HOSTILE)
def test_filter_values_stay_values(layer, value):
    [[back]] = sql_rows(f"SELECT {literal(value)}")
    assert back == value
    before = sql_rows("SELECT count() FROM gold.fct_applications")
    none = ask(layer, ["application_count"], [CONTRACT], [Filter(INCOME, "in", (value,))])
    assert none["rows"] == []
    everything = ask(layer, ["application_count"], filters=[Filter(INCOME, "not_in", (value,))])
    assert everything["rows"] == [{"application_count": before[0][0]}]
    for sql in (none["sql"], everything["sql"]):
        assert not any(token in sql for token in ("{{", "{%", "{#", "[[", "/*", "--", ";"))
    assert sql_rows("SELECT count() FROM gold.fct_applications") == before


@pytest.mark.parametrize(
    ("arguments", "code", "message"),
    [
        ({"metrics": ["revenue"]}, "invalid_argument", "application_count"),
        ({"metrics": []}, "invalid_argument", "1 to 5"),
        ({"group_by": ["application__code_gender"]}, "invalid_argument", INCOME),
        ({"group_by": ["metric_time__hour"]}, "invalid_argument", MONTH),
        ({"group_by": [MONTH, "metric_time__day"]}, "invalid_argument", "one time grain"),
        ({"filters": [Filter("application__code_gender", "in", ("F",))]}, "invalid_argument",
         CONTRACT),
        ({"filters": [Filter(INCOME, "like", ("F",))]}, "invalid_argument", "not_in"),
        ({"filters": [Filter(INCOME, "in", ())]}, "invalid_argument", "values"),
        ({"start": dt.date(2025, 1, 2), "end": dt.date(2025, 1, 1)}, "invalid_argument", "after"),
        ({"limit": 1001}, "invalid_argument", "1000"),
        ({"group_by": ["metric_time__day"], "limit": 5}, "limit_exceeded", "5 rows"),
    ],
)  # fmt: skip
def test_refused_requests(layer, arguments, code, message):
    with pytest.raises(ToolFailure, match=message) as failure:
        ask(layer, **{"metrics": ["application_count"]} | arguments)
    assert failure.value.code == code


def test_slow_queries_time_out(layer, monkeypatch):
    monkeypatch.setattr(layer, "timeout", 1)
    with pytest.raises(ToolFailure) as failure:
        layer._run("SELECT sleep(1.5) FROM numbers(2) SETTINGS max_block_size = 1")
    assert failure.value.code == "timeout"


def test_identical_queries_are_cached_until_the_data_changes(layer):
    first = ask(layer, ["application_count"], [INCOME])
    assert ask(layer, ["application_count"], [INCOME])["ran_at"] == first["ran_at"]
    client = db.clickhouse()
    client.command("CREATE TABLE gold._probe (x UInt8) ENGINE = MergeTree ORDER BY x")
    try:
        client.command("INSERT INTO gold._probe VALUES (1)")
        assert ask(layer, ["application_count"], [INCOME])["ran_at"] > first["ran_at"]
    finally:
        client.command("DROP TABLE gold._probe SYNC")


@pytest.fixture(scope="module")
def url(layer) -> Iterator[str]:
    app = build_app(build_server(layer, ContextSearch(layer.project)), TOKEN, layer.ready)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    thread = threading.Thread(target=server.run, args=([sock],), daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.05)
    yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    server.should_exit = True
    thread.join(10)


def call(url: str, *calls: tuple[str, dict]) -> tuple[list[str], list]:
    async def run():
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with httpx2.AsyncClient(headers=headers, timeout=60, trust_env=False) as http:
            async with Client(streamable_http_client(f"{url}/mcp", http_client=http)) as client:
                tools = [tool.name for tool in (await client.list_tools()).tools]
                results = await asyncio.gather(*(client.call_tool(n, a) for n, a in calls))
                return tools, results

    return asyncio.run(run())


def test_over_mcp(url):
    assert httpx2.get(f"{url}/readyz", trust_env=False).status_code == 200
    assert httpx2.post(f"{url}/mcp", json={}, trust_env=False).status_code == 401
    query = {"metrics": ["default_rate"], "group_by": [MONTH],
             "filters": [{"dimension": INCOME, "op": "in", "values": ["Working"]}],
             "start_date": "2024-01-01", "end_date": "2024-12-31"}  # fmt: skip
    tools, [listing, answer, lineage, unknown, *parallel] = call(
        url,
        ("list_metrics", {}),
        ("query_metric", query),
        ("metric_lineage", {"metric": "late_payment_rate"}),
        ("query_metric", {"metrics": ["nope"]}),
        *[("query_metric", {"metrics": ["late_payment_rate"], "group_by": [CONTRACT]})] * 8,
    )
    assert sorted(tools) == ["list_metrics", "metric_lineage", "query_metric", "search_context"]

    listing = listing.structured_content
    catalogue = {m["name"]: m for m in listing["metrics"]}
    assert catalogue["application_count"]["additive"]
    assert catalogue["total_credit_amount"]["additive"]
    assert not any(catalogue[m]["additive"] for m in
                   ("default_rate", "avg_credit_amount", "cumulative_credit_amount"))  # fmt: skip
    assert {m: catalogue[m]["count_metric"] for m in METRICS} == {
        "application_count": "application_count",
        "default_rate": "labelled_application_count",
        "total_credit_amount": "application_count",
        "avg_credit_income_ratio": "credit_income_ratio_count",
        "avg_credit_amount": "application_count",
        "late_payment_rate": "installment_count",
    }
    assert catalogue["default_rate"]["dimensions"] == [
        {"name": "metric_time", "kind": "time",
         "grains": ["day", "week", "month", "quarter", "year"]},
        {"name": CONTRACT, "kind": "categorical", "grains": []},
        {"name": INCOME, "kind": "categorical", "grains": []},
    ]  # fmt: skip
    assert "code_gender" not in json.dumps(listing)
    assert listing["data_from"] < listing["data_to"]

    answer = answer.structured_content
    assert answer["columns"] == [MONTH, "default_rate"]
    assert answer["row_count"] == len(answer["rows"]) > 0
    assert answer["rows"][0][MONTH].startswith("2024-")
    assert set(answer) == {"columns", "rows", "row_count", "sql", "ran_at", "suppressed_groups"}

    assert lineage.structured_content == {
        "model": "fct_installments",
        "upstream": ["applications", "installments_payments"],
        "owner": "data-platform",
        "description": "Share of paid instalments paid after the due date.",
    }
    assert unknown.is_error
    text = unknown.content[0].text
    assert json.loads(text[text.index("{") :])["error"]["code"] == "invalid_argument"
    assert len({json.dumps(r.structured_content["rows"]) for r in parallel}) == 1
