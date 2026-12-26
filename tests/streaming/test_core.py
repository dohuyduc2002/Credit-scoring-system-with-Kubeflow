"""The application features, merge and bureau feature logic, without Flink."""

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


# A row of record.application as Debezium delivers it (only the columns the features use).
APPLICATION = {
    "sk_id_curr": 7, "amt_income_total": 100000.0, "amt_credit": 300000.0, "amt_annuity": 15000.0,
    "amt_goods_price": 250000.0, "cnt_children": 1, "cnt_fam_members": 3.0,
    "region_population_relative": 0.02, "region_rating_client": 2, "days_birth": -12000,
    "days_employed": -900, "days_registration": -3000.0, "days_id_publish": -1500,
    "own_car_age": None, "ext_source_1": 0.1, "ext_source_2": 0.2, "ext_source_3": 0.3,
    "name_contract_type": "Cash loans", "code_gender": "F", "flag_own_car": "N",
    "flag_own_realty": "Y", "name_income_type": "Working", "name_education_type": "Higher education",
    "name_family_status": "Married", "name_housing_type": "House / apartment",
    "occupation_type": None, "organization_type": "School",
}  # fmt: skip


def applied(op: str = "c", lsn: int = 100, **values) -> Change:
    return Change("application", op, lsn, lsn * 10, APPLICATION | values)


def test_application_features_copy_the_row_and_derive_the_rest():
    features = core.application_features(APPLICATION)
    assert tuple(sorted(features)) == tuple(sorted(core.APPLICATION_FEATURES))
    assert features["cnt_children"] == 1.0 and isinstance(features["cnt_children"], float)
    assert features["age_years"] == 12000 / 365.25
    assert features["employed_years"] == 900 / 365.25
    assert features["registration_years"] == 3000 / 365.25
    assert features["id_publish_years"] == 1500 / 365.25
    assert features["own_car_age"] is None and features["occupation_type"] is None
    # Added left to right like the SQL; sum() would give 0.19999999999999998.
    assert features["ext_source_mean"] == (0.1 + 0.2 + 0.3) / 3 != sum([0.1, 0.2, 0.3]) / 3
    assert features["credit_income_ratio"] == 3.0
    assert features["annuity_income_ratio"] == 0.15
    assert features["credit_goods_ratio"] == 1.2
    assert features["code_gender"] == "F" and features["organization_type"] == "School"


def test_the_sources_not_applicable_codes_are_null():
    features = core.application_features(
        APPLICATION | {"days_employed": 365243, "code_gender": "XNA", "organization_type": "XNA",
                       "flag_own_car": "XNA"}  # fmt: skip
    )
    assert features["employed_years"] is None
    assert features["code_gender"] is None and features["organization_type"] is None
    assert features["flag_own_car"] == "XNA"  # only the two columns silver cleans


def test_ratios_and_means_with_missing_or_zero_inputs_are_null():
    features = core.application_features(
        APPLICATION | {"amt_income_total": 0.0, "amt_goods_price": None, "ext_source_1": None,
                       "ext_source_3": None, "days_employed": 0}  # fmt: skip
    )
    assert features["credit_income_ratio"] is features["annuity_income_ratio"] is None
    assert features["credit_goods_ratio"] is None
    assert features["ext_source_mean"] == 0.2
    assert features["employed_years"] == 0.0
    nothing = core.application_features({"sk_id_curr": 7})
    assert nothing == dict.fromkeys(core.APPLICATION_FEATURES)


def test_application_changes_are_published_once_each_and_deletes_keep_the_last_row():
    version, out = MapDict(), []
    for change in (applied(lsn=10), applied(lsn=10), applied(op="u", lsn=30, amt_credit=1.0),
                   applied(op="u", lsn=20, amt_credit=2.0), applied(op="d", lsn=40),
                   applied(op="u", lsn=35, amt_credit=3.0), applied(lsn=50, amt_credit=4.0)):
        out += list(core.apply_application(version, change))  # fmt: skip
    records = [record for kind, record in out if kind == "features"]
    assert [kind for kind, _ in out].count("duplicate") == 3
    assert [(r["source_lsn"], r["amt_credit"]) for r in records] == [
        (10, 300000.0),
        (30, 1.0),
        (50, 4.0),
    ]
    assert records[0]["sk_id_curr"] == 7 and records[0]["event_timestamp"] == 100


def test_an_application_delete_needs_only_the_key():
    change = core.parse_change("application", {
        "op": "d", "before": {"sk_id_curr": 7}, "after": None, "source": {"lsn": 9, "ts_ms": 5},
    })  # fmt: skip
    assert list(core.apply_application(MapDict(), change)) == []


@pytest.mark.parametrize(
    ("column", "value", "reason"),
    [
        ("sk_id_curr", None, "sk_id_curr"),
        ("amt_credit", "12", "amt_credit is not a number"),
        ("days_birth", "1980-01-01", "days_birth is not a number"),
        ("code_gender", 1, "code_gender is not a string"),
    ],
)
def test_an_application_that_cannot_be_encoded_says_why(column, value, reason):
    envelope = {"op": "c", "after": APPLICATION | {column: value}, "source": {"lsn": 1}}
    with pytest.raises(ValueError, match=reason):
        core.parse_change("application", envelope)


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
