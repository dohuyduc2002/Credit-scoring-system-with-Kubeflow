"""MetricFlow on ClickHouse (an experimental renderer) checked against hand-written SQL."""

from collections.abc import Callable, Iterator

import pytest

from data_platform import db
from data_platform.ingestion.metrics import parsed_project
from tests.data_platform.metric_oracle import (
    GRAINS,
    METRICS,
    expected,
    expected_cumulative,
    mf,
    mf_saved_query,
)

CONTRACT = "application__name_contract_type"
CUMULATIVE = "cumulative_credit_amount"


@pytest.fixture(scope="module")
def run(warehouse) -> Iterator[Callable[..., None]]:
    with parsed_project() as runner:
        yield runner


def assert_same(got: dict, want: dict, column: int = 0) -> None:
    assert want and set(got) == set(want)
    for key, values in want.items():
        if (
            values[0] is None
        ):  # e.g. the default rate of a group with no labelled application
            assert got[key][column] is None, key
        else:
            assert got[key][column] == pytest.approx(values[0], rel=1e-9), key


@pytest.mark.parametrize("metric", METRICS)
def test_metric_by_month_and_contract_type(run, metric):
    got = mf(run, [metric], ["metric_time__month", CONTRACT])
    assert_same(got, expected(metric, "month", CONTRACT))


@pytest.mark.parametrize("metric", METRICS)
def test_metric_total(run, metric):
    assert_same(mf(run, [metric]), expected(metric))


@pytest.mark.parametrize("grain", GRAINS)
@pytest.mark.parametrize("metric", ["default_rate", "late_payment_rate"])
def test_metric_by_time_grain(run, metric, grain):
    assert_same(mf(run, [metric], [f"metric_time__{grain}"]), expected(metric, grain))


@pytest.mark.parametrize("grain", GRAINS)
def test_cumulative_metric_by_time_grain(run, grain):
    got = mf(run, [CUMULATIVE], [f"metric_time__{grain}"])
    last = db.clickhouse().query(
        "SELECT max(application_date) FROM gold.fct_applications"
    )
    end = last.result_rows[0][0].isoformat()
    got = {
        k: v for k, v in got.items() if k[0] <= end
    }  # MetricFlow runs on to the spine's end
    assert_same(got, expected_cumulative(grain))


def test_cumulative_total_and_time_range(run):
    assert_same(mf(run, [CUMULATIVE]), expected_cumulative(None))
    bounds = ("--start-time", "2024-03-05", "--end-time", "2024-03-20")
    assert_same(
        mf(run, [CUMULATIVE], ["metric_time__day"], *bounds),
        expected_cumulative("day", "day BETWEEN '2024-03-05' AND '2024-03-20'"),
    )


def test_dimension_filter(run):
    where = "{{ Dimension('application__name_contract_type') }} = 'Cash loans'"
    assert_same(
        mf(run, ["application_count"], ["metric_time__month"], "--where", where),
        expected(
            "application_count", "month", where="a.name_contract_type = 'Cash loans'"
        ),
    )


def test_saved_query(run):
    metrics = ["application_count", "default_rate", "total_credit_amount"]
    got = mf_saved_query(run, "monthly_application_risk", metrics)
    for column, metric in enumerate(metrics):
        assert_same(got, expected(metric, "month", CONTRACT), column)


def test_two_fact_tables_in_one_query(run):
    metrics = ["late_payment_rate", "default_rate"]
    got = mf(run, metrics, [CONTRACT])
    for column, metric in enumerate(metrics):
        assert_same(got, expected(metric, None, CONTRACT), column)
