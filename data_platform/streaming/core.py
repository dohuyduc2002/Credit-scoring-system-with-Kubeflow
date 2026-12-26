"""The streaming transformations, independent of Flink.

The application, keyed by sk_id_curr: computes the thirty application features of
gold.feat_applicant_credit from the changed row, exactly as dbt does
(dbt/models/silver/applications.sql and dbt/models/gold/feat_applicant_credit.sql).

The bureau history, in two keyed stages:

* merge, keyed by sk_id_bureau: joins a bureau credit with its monthly balances, drops
  duplicate and out-of-order changes by LSN, and remembers deletes;
* features, keyed by sk_id_curr: keeps the applicant's live bureau credits and recomputes the
  six bureau features of gold.feat_applicant_credit after every change.

State objects are anything with get/put/remove/items: Flink MapState, or MapDict in tests.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import reduce
from operator import add

# The fields of the two feature topics, ai_platform/features/names.py for the code that must not
# import it (the images of the job and the writer carry data_platform only; a test compares them).
# Application features: numbers copied from the row ...
APPLICATION_COPIED = (
    "amt_income_total",
    "amt_credit",
    "amt_annuity",
    "amt_goods_price",
    "cnt_children",
    "cnt_fam_members",
    "region_population_relative",
    "region_rating_client",
)
# ... years before the application, from the source's negative day offsets ...
APPLICATION_YEARS = {
    "age_years": "days_birth",
    "employed_years": "days_employed",
    "registration_years": "days_registration",
    "id_publish_years": "days_id_publish",
}
EXT_SOURCES = ("ext_source_1", "ext_source_2", "ext_source_3")
# ... and categories.
APPLICATION_TEXTS = (
    "name_contract_type",
    "code_gender",
    "flag_own_car",
    "flag_own_realty",
    "name_income_type",
    "name_education_type",
    "name_family_status",
    "name_housing_type",
    "occupation_type",
    "organization_type",
)
APPLICATION_FEATURES = (
    *APPLICATION_COPIED,
    *APPLICATION_YEARS,
    "own_car_age",
    *EXT_SOURCES,
    "ext_source_mean",
    "credit_income_ratio",
    "annuity_income_ratio",
    "credit_goods_ratio",
    *APPLICATION_TEXTS,
)
BUREAU_FEATURES = (
    "bureau_loan_count",
    "bureau_active_count",
    "bureau_credit_sum",
    "bureau_debt_sum",
    "bureau_overdue_sum",
    "bureau_days_credit_max",
)
# The source encodes "not applicable" as these values; silver turns them into nulls.
DAYS_EMPLOYED_SENTINEL = 365243
XNA_COLUMNS = ("code_gender", "organization_type")

SEVERE_STATUSES = ("3", "4", "5")
SEVERE_THRESHOLD = 3.0
ALERT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "credit-platform/risk-alerts")
# The captured tables. Their order is the order in which the job plans its Kafka sources, which
# numbers the source operators in a savepoint: add new tables at the end.
KEY_COLUMNS = {
    "bureau": ("sk_id_bureau", "sk_id_curr"),
    "bureau_balance": ("sk_id_bureau", "months_balance"),
    "application": ("sk_id_curr",),
}
NUMERIC_COLUMNS = {
    "bureau": ("days_credit", "amt_credit_sum", "amt_credit_sum_debt", "amt_credit_sum_overdue"),
    "bureau_balance": (),
    "application": (
        *APPLICATION_COPIED,
        *APPLICATION_YEARS.values(),
        "own_car_age",
        *EXT_SOURCES,
    ),
}
TEXT_COLUMNS = {"application": APPLICATION_TEXTS}


class MapDict(dict):
    """A dict with the method names of Flink's MapState."""

    put = dict.__setitem__

    def remove(self, key) -> None:
        self.pop(key, None)


@dataclass
class Change:
    """One Debezium change event, reduced to what the job uses."""

    table: str
    op: str  # c, u, d or r (snapshot read)
    lsn: int
    ts_us: int
    row: dict  # the row after the change; for a delete, the row before it


def parse_change(table: str, envelope: dict) -> Change:
    """Validate a decoded Debezium envelope; raises ValueError with the reason."""
    op = envelope.get("op")
    if op not in ("c", "u", "d", "r"):
        raise ValueError(f"unsupported operation {op!r}")
    row = envelope.get("before" if op == "d" else "after")
    if not isinstance(row, dict):
        raise ValueError(f"operation {op} without a row image")
    for column in KEY_COLUMNS[table]:
        if not isinstance(row.get(column), int):
            raise ValueError(f"{column} is missing or not an integer")
    for column in NUMERIC_COLUMNS[table]:
        if not isinstance(row.get(column), int | float | None):
            raise ValueError(f"{column} is not a number")
    for column in TEXT_COLUMNS.get(table, ()):
        if not isinstance(row.get(column), str | None):
            raise ValueError(f"{column} is not a string")
    source = envelope.get("source") or {}
    if not isinstance(source.get("lsn"), int):
        raise ValueError("source.lsn is missing")
    ts_us = source.get("ts_us") or (source.get("ts_ms") or 0) * 1000
    return Change(table, op, source["lsn"], ts_us, row)


def alert(rule: str, key: str, sk_id_curr: int, value: float, threshold: float,
          lsn: int, ts_us: int) -> dict:  # fmt: skip
    return {
        "alert_id": str(uuid.uuid5(ALERT_NAMESPACE, f"{rule}|{key}|{lsn}")),
        "sk_id_curr": sk_id_curr,
        "rule": rule,
        "observed_value": value,
        "threshold": threshold,
        "event_timestamp": ts_us,
    }


# --- the application: keyed by sk_id_curr ---------------------------------------------------


def _ratio(numerator: float | None, denominator: float | None) -> float | None:
    """``numerator / nullIf(denominator, 0)``."""
    if numerator is None or denominator is None or denominator == 0:
        return None
    return numerator / denominator


def application_features(row: dict) -> dict:
    """The application features of a row of record.application.

    Bit for bit what dbt computes, so that the model is served what it was trained on
    (tests/data_platform/test_feature_parity.py).
    """

    def number(column: str) -> float | None:
        value = row.get(column)
        return None if value is None else float(value)

    features: dict = {
        name: number(name) for name in (*APPLICATION_COPIED, "own_car_age", *EXT_SOURCES)
    }
    for name, column in APPLICATION_YEARS.items():
        days = row.get(column)
        if column == "days_employed" and days == DAYS_EMPLOYED_SENTINEL:
            days = None
        features[name] = None if days is None else -days / 365.25
    # Added left to right, as the SQL does; the built-in sum() would compensate the rounding.
    known = [features[name] for name in EXT_SOURCES if features[name] is not None]
    features["ext_source_mean"] = reduce(add, known) / len(known) if known else None
    income, credit = features["amt_income_total"], features["amt_credit"]
    features["credit_income_ratio"] = _ratio(credit, income)
    features["annuity_income_ratio"] = _ratio(features["amt_annuity"], income)
    features["credit_goods_ratio"] = _ratio(credit, features["amt_goods_price"])
    for name in APPLICATION_TEXTS:
        value = row.get(name)
        features[name] = None if value == "XNA" and name in XNA_COLUMNS else value
    return features


def apply_application(version, change: Change) -> Iterator[tuple[str, object]]:
    """Yield ("features", record) or ("duplicate", None). `version` maps 0 to the LSN of the
    newest change applied, a delete included.

    A delete publishes nothing: a row cannot be removed from the online store by a push, so the
    last one pushed stays. Its LSN is remembered against older changes delivered again.
    """
    seen = version.get(0)
    if seen is not None and change.lsn <= seen:
        yield "duplicate", None
        return
    version.put(0, change.lsn)
    if change.op == "d":
        return
    record = {
        "sk_id_curr": change.row["sk_id_curr"],
        "event_timestamp": change.ts_us,
        "source_lsn": change.lsn,
    }
    yield "features", record | application_features(change.row)


# --- stage 1: keyed by sk_id_bureau -------------------------------------------------------


@dataclass
class MergeState:
    """bureau/balances hold live rows; *_deleted hold delete markers (which may expire)."""

    bureau: object  # {0: (lsn, row)}
    bureau_deleted: object  # {0: (lsn, sk_id_curr)}
    balances: object  # {months_balance: (lsn, status)}
    balances_deleted: object  # {months_balance: lsn}
    orphans: object  # balances seen before their bureau row: {months_balance: (lsn, status, ts)}


def _merged(bureau: dict, months: int, status: str | None, lsn: int, ts_us: int,
            deleted: bool) -> tuple[str, dict]:  # fmt: skip
    updated = datetime.fromtimestamp(ts_us / 1_000_000, UTC).isoformat()
    record = bureau | {
        "months_balance": months,
        "status": status,
        "updated": updated,
        "source_lsn": lsn,
        "is_deleted": deleted,
    }
    return "merged", record


def _severe(balances) -> list[str]:
    return [status for _, (_, status) in balances.items() if status in SEVERE_STATUSES]


def merge(state: MergeState, change: Change) -> Iterator[tuple[str, object]]:
    """Yield ("merged", record), ("credit", event), ("alert", record) or ("duplicate", None)."""
    if change.table == "bureau":
        yield from _merge_bureau(state, change)
    else:
        yield from _merge_balance(state, change)


def _merge_bureau(state: MergeState, change: Change) -> Iterator[tuple[str, object]]:
    live, dead = state.bureau.get(0), state.bureau_deleted.get(0)
    seen = max((entry[0] for entry in (live, dead) if entry), default=-1)
    if change.lsn <= seen:
        yield "duplicate", None
        return
    old = live[1] if live else None
    bureau_id = change.row["sk_id_bureau"]
    for months, (lsn, status, _) in list(state.orphans.items()):
        state.balances.put(months, (lsn, status))
        state.orphans.remove(months)

    if change.op == "d":
        state.bureau.remove(0)
        state.bureau_deleted.put(0, (change.lsn, change.row["sk_id_curr"]))
        owner = old or change.row
        for months, (lsn, status) in sorted(state.balances.items()):
            yield _merged(owner, months, status, max(lsn, change.lsn), change.ts_us, True)
        yield "credit", (owner["sk_id_curr"], bureau_id, None, change)
        return

    row = change.row
    state.bureau.put(0, (change.lsn, row))
    state.bureau_deleted.remove(0)
    if old and old["sk_id_curr"] != row["sk_id_curr"]:
        yield "credit", (old["sk_id_curr"], bureau_id, None, change)
    for months, (lsn, status) in sorted(state.balances.items()):
        yield _merged(row, months, status, max(lsn, change.lsn), change.ts_us, False)
    yield "credit", (row["sk_id_curr"], bureau_id, row, change)
    # Balances that waited for this credit can only now be attributed to an applicant.
    severe = _severe(state.balances)
    if old is None and severe and change.op != "r":
        yield "alert", alert("severe_delinquency", str(bureau_id), row["sk_id_curr"],
                             float(max(severe)), SEVERE_THRESHOLD, change.lsn, change.ts_us)  # fmt: skip


def _merge_balance(state: MergeState, change: Change) -> Iterator[tuple[str, object]]:
    months, status = change.row["months_balance"], change.row.get("status")
    live, dead = state.balances.get(months), state.balances_deleted.get(months)
    orphan = state.orphans.get(months)
    seen = max([entry[0] for entry in (live, orphan) if entry] + [dead or -1])
    if change.lsn <= seen:
        yield "duplicate", None
        return
    bureau = state.bureau.get(0)
    severe_before = bool(_severe(state.balances))

    if change.op == "d":
        state.balances.remove(months)
        state.orphans.remove(months)
        state.balances_deleted.put(months, change.lsn)
    else:
        state.balances_deleted.remove(months)
        if bureau is None and state.bureau_deleted.get(0) is None:
            state.orphans.put(months, (change.lsn, status, change.ts_us))
            return
        state.balances.put(months, (change.lsn, status))

    if bureau is None:
        return
    lsn, row = bureau
    yield _merged(row, months, status, max(lsn, change.lsn), change.ts_us, change.op == "d")
    if change.op in ("c", "u") and not severe_before and status in SEVERE_STATUSES:
        yield "alert", alert("severe_delinquency", str(row["sk_id_bureau"]), row["sk_id_curr"],
                             float(status), SEVERE_THRESHOLD, change.lsn, change.ts_us)  # fmt: skip


# --- stage 2: keyed by sk_id_curr ---------------------------------------------------------


def _total(values: list[float | None]) -> float:
    """dbt's stable_sum wrapped in ifNull(..., 0): sorted, plain left-to-right addition.

    Not the built-in sum(), which compensates rounding and would differ in the last bits.
    """
    return reduce(add, sorted(v for v in values if v is not None), 0.0)


def bureau_features(credits: list[tuple]) -> dict:
    """The six features from (active, amt, debt, overdue, days_credit) of every live credit."""
    # Point in time: the dbt fact table keeps only days_credit <= 0.
    rows = [c for c in credits if c[4] is not None and c[4] <= 0]
    return {
        "bureau_loan_count": float(len(rows)),
        "bureau_active_count": float(sum(1 for c in rows if c[0])),
        "bureau_credit_sum": _total([c[1] for c in rows]),
        "bureau_debt_sum": _total([c[2] for c in rows]),
        "bureau_overdue_sum": _total([c[3] for c in rows]),
        "bureau_days_credit_max": float(max(c[4] for c in rows)) if rows else None,
    }


def apply_credit(credits, meta, event: tuple) -> Iterator[tuple[str, dict]]:
    """Apply one credit change of an applicant. `meta` maps 0 to (version, event_time_us).

    source_lsn is strictly increasing per applicant: the two source tables are read
    independently, so a later result can stem from a change with a lower LSN.
    """
    sk_id_curr, bureau_id, row, change = event
    before = bureau_features([v for _, v in credits.items()])["bureau_overdue_sum"]
    if row is None:
        credits.remove(bureau_id)
    else:
        credits.put(
            bureau_id,
            (
                row.get("credit_active") == "Active",
                row.get("amt_credit_sum"),
                row.get("amt_credit_sum_debt"),
                row.get("amt_credit_sum_overdue"),
                row.get("days_credit"),
            ),
        )
    features = bureau_features([v for _, v in credits.items()])
    version, event_time = meta.get(0) or (0, 0)
    version = max(change.lsn, version + 1)
    event_time = max(change.ts_us, event_time)
    meta.put(0, (version, event_time))
    yield (
        "features",
        {"sk_id_curr": sk_id_curr, "event_timestamp": event_time, "source_lsn": version} | features,
    )
    overdue = features["bureau_overdue_sum"]
    # A snapshot read is history being loaded, not a change worth a review.
    if change.op != "r" and before == 0 and overdue > 0:
        yield (
            "alert",
            alert("new_overdue", str(sk_id_curr), sk_id_curr, overdue, 0.0, version, event_time),
        )
