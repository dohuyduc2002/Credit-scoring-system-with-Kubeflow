"""The streaming transformations, independent of Flink.

Two keyed stages:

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

SEVERE_STATUSES = ("3", "4", "5")
SEVERE_THRESHOLD = 3.0
ALERT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "credit-platform/risk-alerts")
KEY_COLUMNS = {
    "bureau": ("sk_id_bureau", "sk_id_curr"),
    "bureau_balance": ("sk_id_bureau", "months_balance"),
}
NUMERIC_COLUMNS = {
    "bureau": ("days_credit", "amt_credit_sum", "amt_credit_sum_debt", "amt_credit_sum_overdue"),
    "bureau_balance": (),
}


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
        "is_deleted": int(deleted),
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
