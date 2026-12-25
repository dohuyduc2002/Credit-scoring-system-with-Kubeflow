"""Features and metrics where ClickHouse's defaults differ from standard SQL."""

from collections.abc import Iterator
from datetime import date

import pytest

from data_platform import db
from data_platform.ingestion.load import load
from data_platform.ingestion.metrics import parsed_project, run_dbt_tool
from tests.data_platform.edge_cases import (
    ALL_NULL_HISTORY,
    ANCIENT,
    FUTURE_ONLY,
    NO_HISTORY,
    ZERO_DENOMINATORS,
    write_edge_landing,
)
from tests.data_platform.metric_oracle import expected, mf
from tests.data_platform.servers import servers


@pytest.fixture(scope="module")
def edge(landing, tmp_path_factory) -> Iterator[dict[int, dict]]:
    """The edge-case batch built on its own pair of servers; yields features by applicant."""
    out = write_edge_landing(landing, tmp_path_factory.mktemp("edge"))
    for _ in servers(tmp_path_factory.mktemp("edge-dbt")):
        load(str(out), "edge")
        run_dbt_tool("dbt", "build")
        rows = (
            db.clickhouse()
            .query_arrow("SELECT * FROM gold.feat_applicant_credit")
            .to_pylist()
        )
        yield {row["sk_id_curr"]: row for row in rows}


def test_missing_history_is_null_and_counts_are_zero(edge):
    row = edge[NO_HISTORY]
    for name in ("bureau_days_credit_max", "prev_approved_rate", "inst_late_payment_rate",
                 "inst_payment_ratio_mean", "pos_dpd_max", "cc_utilization_avg",
                 "ext_source_mean", "employed_years", "cnt_children",
                 "region_rating_client"):  # fmt: skip
        assert row[name] is None, name
    assert row["bureau_loan_count"] == row["bureau_credit_sum"] == 0
    assert row["prev_application_count"] == 0


def test_zero_denominators_are_null_not_infinity(edge):
    row = edge[ZERO_DENOMINATORS]
    assert row["credit_income_ratio"] is None
    assert row["annuity_income_ratio"] is None
    assert row["credit_goods_ratio"] is None


def test_all_null_aggregates(edge):
    row = edge[ALL_NULL_HISTORY]
    assert (row["bureau_loan_count"], row["bureau_debt_sum"]) == (1, 0)
    assert (row["prev_application_count"], row["prev_approved_rate"]) == (1, None)
    assert row["inst_late_payment_rate"] is None  # no payment date
    assert row["inst_payment_ratio_mean"] is None  # amt_instalment = 0
    assert row["cc_utilization_avg"] is None  # credit limit 0
    assert row["pos_dpd_max"] is None
    assert row["code_gender"] is None


def test_history_after_the_application_is_ignored(edge):
    row = edge[FUTURE_ONLY]
    assert row["bureau_loan_count"] == row["prev_application_count"] == 0
    assert row["inst_late_payment_rate"] is None
    assert row["pos_dpd_max"] is None
    assert row["cc_utilization_avg"] is None


def test_dates_before_1970_are_not_clamped(edge):
    assert edge[ANCIENT]["inst_late_payment_rate"] == 0.5
    due = db.clickhouse().query(
        f"SELECT due_date FROM gold.fct_installments WHERE sk_id_curr = {ANCIENT} LIMIT 1"
    )
    assert due.result_rows[0][0] < date(1970, 1, 1)
    with parsed_project() as run:
        got = mf(run, ["late_payment_rate"], ["metric_time__month"])
    want = expected("late_payment_rate", "month")
    assert set(got) == set(want)
    assert min(got)[0] < "1970"
