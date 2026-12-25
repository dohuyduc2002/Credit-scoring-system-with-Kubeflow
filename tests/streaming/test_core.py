"""The merge and feature logic, without Flink."""

from __future__ import annotations

import itertools

import pytest

from data_platform.streaming import core
from data_platform.streaming.core import Change, MapDict, MergeState

LSN = itertools.count(100)


class Job:
    """The two keyed stages wired as in flink/job.py."""

    def __init__(self) -> None:
        self.merge_state: dict[int, MergeState] = {}
        self.applicants: dict[int, tuple[MapDict, MapDict]] = {}
        self.features: dict[int, dict] = {}
        self.merged: list[dict] = []
        self.alerts: list[dict] = []
        self.emitted = 0
        self.duplicates = 0

    def feed(self, change: Change) -> Change:
        key = change.row["sk_id_bureau"]
        state = self.merge_state.setdefault(key, MergeState(*(MapDict() for _ in range(5))))
        for kind, payload in core.merge(state, change):
            if kind == "merged":
                self.merged.append(payload)
            elif kind == "alert":
                self.alerts.append(payload)
            elif kind == "duplicate":
                self.duplicates += 1
            else:
                credits, meta = self.applicants.setdefault(payload[0], (MapDict(), MapDict()))
                for output, value in core.apply_credit(credits, meta, payload):
                    if output == "alert":
                        self.alerts.append(value)
                    else:
                        self.features[value["sk_id_curr"]] = value
                        self.emitted += 1
        return change


def credit(bureau=1, applicant=7, op="c", lsn=None, **values) -> Change:
    row = {"sk_id_bureau": bureau, "sk_id_curr": applicant, "credit_active": "Active",
           "days_credit": -100, "amt_credit_sum": 1000.0, "amt_credit_sum_debt": 400.0,
           "amt_credit_sum_overdue": 0.0} | values  # fmt: skip
    lsn = next(LSN) if lsn is None else lsn
    return Change("bureau", op, lsn, lsn * 10, row)


def balance(bureau=1, month=0, status="0", op="c", lsn=None) -> Change:
    row = {"sk_id_bureau": bureau, "months_balance": month, "status": status}
    lsn = next(LSN) if lsn is None else lsn
    return Change("bureau_balance", op, lsn, lsn * 10, row)


def six(job: Job, applicant: int = 7) -> tuple:
    row = job.features[applicant]
    return tuple(row[n] for n in ("bureau_loan_count", "bureau_active_count", "bureau_credit_sum",
                                  "bureau_debt_sum", "bureau_overdue_sum",
                                  "bureau_days_credit_max"))  # fmt: skip


def test_features_follow_inserts_updates_and_deletes():
    job = Job()
    job.feed(credit(1))
    job.feed(credit(2, days_credit=-5, credit_active="Closed", amt_credit_sum_debt=None))
    assert six(job) == (2.0, 1.0, 2000.0, 400.0, 0.0, -5.0)
    job.feed(credit(1, op="u", amt_credit_sum=1500.0))
    assert six(job) == (2.0, 1.0, 2500.0, 400.0, 0.0, -5.0)
    job.feed(credit(2, op="d"))
    assert six(job) == (1.0, 1.0, 1500.0, 400.0, 0.0, -100.0)
    job.feed(credit(1, op="d"))
    assert six(job) == (0.0, 0.0, 0.0, 0.0, 0.0, None)


def test_history_dated_after_the_application_never_counts():
    job = Job()
    job.feed(credit(1, days_credit=30, amt_credit_sum_overdue=9.0))
    job.feed(credit(2, days_credit=None))
    assert six(job) == (0.0, 0.0, 0.0, 0.0, 0.0, None)
    assert job.alerts == []


def test_sums_add_sorted_values_like_the_dbt_macro():
    amounts = [1e16, 1.0, -1e16, 1.0]
    job = Job()
    for number, amount in enumerate(amounts):
        job.feed(credit(number, amt_credit_sum=amount))
    expected = 0.0
    for amount in sorted(amounts):
        expected += amount
    assert job.features[7]["bureau_credit_sum"] == expected != sum(amounts)


def test_duplicates_and_older_versions_change_nothing():
    job = Job()
    created = job.feed(credit(1, lsn=10))
    month = job.feed(balance(1, lsn=11))
    job.feed(credit(1, op="u", lsn=20, amt_credit_sum=5.0))
    emitted, merged = job.emitted, len(job.merged)
    for again in (created, month, credit(1, op="u", lsn=15, amt_credit_sum=999.0)):
        job.feed(again)
    assert (job.emitted, len(job.merged), job.duplicates) == (emitted, merged, 3)
    assert job.features[7]["bureau_credit_sum"] == 5.0


def test_a_delete_is_remembered_against_late_older_events():
    job = Job()
    created = job.feed(credit(1, lsn=10))
    job.feed(balance(1, lsn=11))
    job.feed(balance(1, lsn=30, op="d"))
    job.feed(credit(1, lsn=40, op="d"))
    job.feed(created)
    job.feed(balance(1, lsn=25, status="5", op="u"))
    assert six(job)[0] == 0.0 and job.alerts == []
    assert [m["is_deleted"] for m in job.merged] == [0, 1]


def test_balances_wait_for_their_credit_and_are_marked_deleted_with_it():
    job = Job()
    job.feed(balance(1, month=0, lsn=1))
    job.feed(balance(1, month=-1, lsn=2))
    assert job.merged == []
    job.feed(credit(1, lsn=3))
    assert [(m["months_balance"], m["sk_id_curr"], m["source_lsn"]) for m in job.merged] == [
        (-1, 7, 3),
        (0, 7, 3),
    ]
    job.merged.clear()
    job.feed(credit(1, op="d", lsn=4))
    assert [(m["months_balance"], m["is_deleted"]) for m in job.merged] == [(-1, 1), (0, 1)]


def test_a_credit_moved_to_another_applicant_leaves_the_first():
    job = Job()
    job.feed(credit(1, applicant=7))
    job.feed(credit(1, applicant=8, op="u"))
    assert six(job, 7)[0] == 0.0 and six(job, 8)[0] == 1.0


def test_source_lsn_rises_even_when_an_older_position_is_processed_later():
    job = Job()
    job.feed(credit(1, lsn=500))
    job.feed(credit(2, lsn=400))  # another partition, read later
    assert job.features[7]["source_lsn"] == 501
    assert job.features[7]["event_timestamp"] == 5000


def test_new_overdue_fires_once_per_rise_from_zero():
    job = Job()
    job.feed(credit(1))
    for amount in (100.0, 200.0, 0.0, 50.0):
        job.feed(credit(1, op="u", amt_credit_sum_overdue=amount))
    assert [(a["rule"], a["observed_value"]) for a in job.alerts] == [
        ("new_overdue", 100.0),
        ("new_overdue", 50.0),
    ]
    assert len({a["alert_id"] for a in job.alerts}) == 2


def test_severe_delinquency_fires_when_a_credit_first_turns_severe():
    job = Job()
    job.feed(credit(1))
    job.feed(balance(1, month=0, status="3"))
    job.feed(balance(1, month=-1, status="4"))
    job.feed(balance(1, month=0, status="0", op="u"))
    job.feed(balance(1, month=-1, status="C", op="u"))
    job.feed(balance(1, month=-1, status="5", op="u"))
    assert [(a["rule"], a["observed_value"], a["sk_id_curr"]) for a in job.alerts] == [
        ("severe_delinquency", 3.0, 7),
        ("severe_delinquency", 5.0, 7),
    ]


def test_a_severe_month_that_arrived_before_its_credit_still_alerts():
    job = Job()
    job.feed(balance(1, status="4"))
    job.feed(credit(1))
    assert [a["rule"] for a in job.alerts] == ["severe_delinquency"]


def test_loading_history_raises_no_alert_but_counts():
    job = Job()
    job.feed(credit(1, op="r", amt_credit_sum_overdue=10.0))
    job.feed(balance(1, op="r", status="5"))
    assert job.alerts == [] and six(job)[4] == 10.0
    job.feed(credit(1, op="u", amt_credit_sum_overdue=20.0))
    assert job.alerts == []  # it was already overdue


@pytest.mark.parametrize(
    ("envelope", "reason"),
    [
        ({"op": "t"}, "unsupported operation"),
        ({"op": "c", "after": None}, "without a row image"),
        ({"op": "c", "after": {"sk_id_bureau": 1}}, "sk_id_curr"),
        ({"op": "c", "after": {"sk_id_bureau": 1, "sk_id_curr": 2, "days_credit": "x"}},
         "days_credit is not a number"),
        ({"op": "c", "after": {"sk_id_bureau": 1, "sk_id_curr": 2}, "source": {}}, "lsn"),
    ],
)  # fmt: skip
def test_unusable_envelopes_say_why(envelope, reason):
    with pytest.raises(ValueError, match=reason):
        core.parse_change("bureau", envelope)


def test_a_delete_envelope_carries_the_old_row():
    change = core.parse_change("bureau_balance", {
        "op": "d", "before": {"sk_id_bureau": 1, "months_balance": -2}, "after": None,
        "source": {"lsn": 9, "ts_ms": 5},
    })  # fmt: skip
    assert (change.lsn, change.ts_us, change.row["months_balance"]) == (9, 5000, -2)
