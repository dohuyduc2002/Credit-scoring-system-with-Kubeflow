"""Build one shard of applicants and their history. Depends only on (config, shard index).

A latent credit quality drives both the observable features and the default flag, and the
flag additionally reacts to affordability and past repayment behaviour, so models have a
real (but noisy) signal to learn.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from .config import GeneratorConfig
from .schema import SENTINEL_DAYS_EMPLOYED, TABLES, synthetic_application_date

HISTORY_TABLES = tuple(name for name in TABLES if name != "applications")
_WEEKDAYS = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"]


@dataclass
class Shard:
    main: dict[str, pd.DataFrame]
    late: dict[str, pd.DataFrame]
    injected: dict[str, dict[str, int]]


def shard_bounds(config: GeneratorConfig, index: int) -> tuple[int, int]:
    base, extra = divmod(config.rows, config.shards)
    start = index * base + min(index, extra)
    return start, start + base + (index < extra)


def _sigmoid(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-x))


def _pick(rng: np.random.Generator, n: int, values: list, weights: list[float]) -> np.ndarray:
    p = np.asarray(weights, dtype=float)
    return np.asarray(values, dtype=object)[rng.choice(len(values), size=n, p=p / p.sum())]


def _children(counts: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Parent index and 0-based sequence number for `counts[i]` children of parent i."""
    parent = np.repeat(np.arange(len(counts)), counts)
    starts = np.repeat(np.cumsum(counts) - counts, counts)
    return parent, np.arange(len(parent)) - starts


def _frame(table: str, data: dict[str, object], n: int) -> pd.DataFrame:
    frame = pd.DataFrame(data, index=pd.RangeIndex(n))
    for name, kind in TABLES[table]:
        if name not in frame:
            frame[name] = None
        if kind == "i":
            frame[name] = frame[name].astype("Int64")
        elif kind == "f":
            frame[name] = frame[name].astype("float64")
    return frame[[name for name, _ in TABLES[table]]]


def _bureau(rng: np.random.Generator, ids: np.ndarray, quality: np.ndarray) -> pd.DataFrame:
    parent, seq = _children(rng.poisson(2.0, len(ids)))
    n = len(parent)
    q = quality[parent]
    credit = np.round(rng.lognormal(12.0, 0.9, n), 2)
    active = rng.random(n) < _sigmoid(-0.5 - 0.4 * q)
    days = -rng.integers(30, 2900, n)
    overdue = np.where(rng.random(n) < _sigmoid(-4.0 - 1.2 * q), rng.lognormal(8.0, 1.0, n), 0.0)
    return _frame(
        "bureau",
        {
            "sk_id_curr": ids[parent],
            "sk_id_bureau": ids[parent] * 100 + seq,
            "credit_active": np.where(active, "Active", "Closed"),
            "credit_currency": "currency 1",
            "days_credit": days,
            "credit_day_overdue": np.where(overdue > 0, rng.integers(1, 90, n), 0),
            "days_credit_enddate": (days + rng.integers(180, 2000, n)).astype(float),
            "days_enddate_fact": np.where(active, np.nan, np.minimum(days + 200, -1)),
            "amt_credit_max_overdue": np.round(overdue * 1.5, 2),
            "cnt_credit_prolong": (rng.random(n) < 0.03).astype(int),
            "amt_credit_sum": credit,
            "amt_credit_sum_debt": np.round(np.where(active, credit * rng.random(n), 0.0), 2),
            "amt_credit_sum_limit": 0.0,
            "amt_credit_sum_overdue": np.round(overdue, 2),
            "credit_type": _pick(rng, n, ["Consumer credit", "Credit card", "Car loan"], [7, 3, 1]),
            "days_credit_update": -rng.integers(1, 30, n),
            "amt_annuity": np.round(credit / 24, 2),
        },
        n,
    )


def _bureau_balance(rng: np.random.Generator, bureau: pd.DataFrame) -> pd.DataFrame:
    parent, seq = _children(rng.integers(0, 12, len(bureau)))
    n = len(parent)
    return _frame(
        "bureau_balance",
        {
            "sk_id_bureau": bureau["sk_id_bureau"].to_numpy()[parent],
            "months_balance": -seq,
            "status": _pick(rng, n, ["0", "C", "X", "1", "2"], [50, 30, 15, 4, 1]),
        },
        n,
    )


def _previous(rng: np.random.Generator, ids: np.ndarray, quality: np.ndarray) -> pd.DataFrame:
    parent, seq = _children(rng.poisson(1.4, len(ids)))
    n = len(parent)
    refused = rng.random(n) < _sigmoid(-1.8 - 1.0 * quality[parent])
    status = np.where(refused, "Refused", _pick(rng, n, ["Approved", "Canceled"], [85, 15]))
    amount = np.round(rng.lognormal(11.6, 0.8, n), 2)
    kind = _pick(rng, n, ["Cash loans", "Consumer loans", "Revolving loans"], [35, 55, 10])
    days = -rng.integers(400, 2800, n)
    return _frame(
        "previous_applications",
        {
            "sk_id_prev": ids[parent] * 100 + seq,
            "sk_id_curr": ids[parent],
            "name_contract_type": kind,
            "amt_annuity": np.round(amount / 18, 2),
            "amt_application": amount,
            "amt_credit": np.round(amount * rng.uniform(0.9, 1.15, n), 2),
            "amt_goods_price": amount,
            "weekday_appr_process_start": _pick(rng, n, _WEEKDAYS, [3, 3, 3, 3, 3, 2, 1]),
            "hour_appr_process_start": rng.integers(8, 20, n),
            "flag_last_appl_per_contract": "Y",
            "nflag_last_appl_in_day": np.ones(n, dtype=int),
            "name_contract_status": status,
            "days_decision": days,
            "code_reject_reason": np.where(refused, "HC", "XAP"),
            "name_client_type": _pick(rng, n, ["Repeater", "New", "Refreshed"], [7, 2, 1]),
            "cnt_payment": rng.choice([6.0, 12.0, 24.0, 36.0], n),
        },
        n,
    )


def _servicing(
    rng: np.random.Generator, previous: pd.DataFrame, quality_by_id: pd.Series
) -> dict[str, pd.DataFrame]:
    """Monthly POS/card balances and instalment payments of the approved previous loans."""
    approved = previous[previous["name_contract_status"] == "Approved"]
    revolving = approved["name_contract_type"] == "Revolving loans"
    out: dict[str, pd.DataFrame] = {}
    for table, loans in (
        ("pos_cash_balance", approved[~revolving]),
        ("credit_card_balance", approved[revolving]),
    ):
        parent, seq = _children(rng.integers(3, 10, len(loans)))
        n = len(parent)
        owner = loans["sk_id_curr"].to_numpy()[parent]
        q = quality_by_id.loc[owner].to_numpy()
        dpd = np.where(rng.random(n) < _sigmoid(-4.0 - 1.3 * q), rng.integers(1, 60, n), 0)
        data: dict[str, object] = {
            "sk_id_prev": loans["sk_id_prev"].to_numpy()[parent],
            "sk_id_curr": owner,
            "months_balance": -(seq + 1),
            "name_contract_status": "Active",
            "sk_dpd": dpd,
            "sk_dpd_def": np.where(dpd > 30, dpd, 0),
        }
        if table == "pos_cash_balance":
            data["cnt_instalment"] = np.full(n, 12.0)
            data["cnt_instalment_future"] = np.maximum(12.0 - seq, 0)
        else:
            limit = rng.choice([45000, 90000, 180000, 270000], n)
            balance = np.round(limit * np.clip(rng.beta(2, 3, n) - 0.12 * q, 0, 1.2), 2)
            data |= {
                "amt_balance": balance,
                "amt_credit_limit_actual": limit,
                "amt_drawings_current": np.round(balance * rng.random(n), 2),
                "amt_total_receivable": balance,
                "amt_payment_total_current": np.round(balance * 0.1, 2),
                "cnt_drawings_current": rng.poisson(2, n),
            }
        out[table] = _frame(table, data, n)

    parent, seq = _children(rng.integers(2, 10, len(approved)))
    n = len(parent)
    owner = approved["sk_id_curr"].to_numpy()[parent]
    q = quality_by_id.loc[owner].to_numpy()
    due = approved["days_decision"].to_numpy(dtype=int)[parent] + 30 * (seq + 1)
    amount = np.round(approved["amt_annuity"].to_numpy()[parent], 2)
    late = rng.random(n) < _sigmoid(-2.6 - 1.3 * q)
    paid_on = due + np.where(late, rng.integers(1, 45, n), -rng.integers(0, 15, n))
    short = late & (rng.random(n) < 0.4)
    out["installments_payments"] = _frame(
        "installments_payments",
        {
            "sk_id_prev": approved["sk_id_prev"].to_numpy()[parent],
            "sk_id_curr": owner,
            "num_instalment_version": 1.0,
            "num_instalment_number": seq + 1,
            "days_instalment": due.astype(float),
            "days_entry_payment": paid_on.astype(float),
            "amt_instalment": amount,
            "amt_payment": np.round(amount * np.where(short, rng.uniform(0.3, 0.95, n), 1.0), 2),
        },
        n,
    )
    return out


def _applications(
    config: GeneratorConfig, rng: np.random.Generator, ids: np.ndarray, quality: np.ndarray
) -> pd.DataFrame:
    n = len(ids)
    pensioner = rng.random(n) < config.sentinel_rate
    age_days = np.where(
        pensioner, rng.integers(55 * 365, 70 * 365, n), rng.integers(21 * 365, 62 * 365, n)
    )
    employed = -np.minimum(rng.gamma(1.5, 1600, n).astype(int) + 30, age_days - 18 * 365)
    income = np.round(rng.lognormal(11.9, 0.45, n) * np.exp(0.12 * quality), -2)
    credit = np.round(income * rng.lognormal(1.1, 0.55, n), -2)
    own_car = rng.random(n) < 0.34
    children = rng.choice(5, n, p=[0.70, 0.20, 0.08, 0.015, 0.005])
    status = _pick(
        rng, n, ["Married", "Single / not married", "Civil marriage", "Widow"], [64, 17, 12, 7]
    )
    region = rng.choice([1, 2, 3], n, p=[0.1, 0.74, 0.16])
    data: dict[str, object] = {
        "sk_id_curr": ids,
        "name_contract_type": _pick(
            rng,
            n,
            ["Cash loans", "Revolving loans"],
            [config.cash_loan_share, 1 - config.cash_loan_share],
        ),
        "code_gender": np.where(rng.random(n) < config.female_share, "F", "M"),
        "flag_own_car": np.where(own_car, "Y", "N"),
        "flag_own_realty": np.where(rng.random(n) < 0.69, "Y", "N"),
        "cnt_children": children,
        "amt_income_total": income,
        "amt_credit": credit,
        "amt_annuity": np.round(credit * rng.uniform(0.03, 0.09, n), 1),
        "amt_goods_price": np.round(credit * rng.uniform(0.8, 1.0, n), -2),
        "name_type_suite": _pick(
            rng, n, ["Unaccompanied", "Family", "Spouse, partner"], [81, 13, 6]
        ),
        "name_income_type": np.where(
            pensioner,
            "Pensioner",
            _pick(rng, n, ["Working", "Commercial associate", "State servant"], [63, 28, 9]),
        ),
        "name_education_type": _pick(
            rng,
            n,
            [
                "Secondary / secondary special",
                "Higher education",
                "Incomplete higher",
                "Lower secondary",
            ],
            [71, 24, 3, 2],
        ),
        "name_family_status": status,
        "name_housing_type": _pick(
            rng,
            n,
            ["House / apartment", "With parents", "Municipal apartment", "Rented apartment"],
            [89, 5, 4, 2],
        ),
        "region_population_relative": np.round(rng.uniform(0.001, 0.072, n), 6),
        "days_birth": -age_days,
        "days_employed": np.where(pensioner, SENTINEL_DAYS_EMPLOYED, employed),
        "days_registration": -rng.integers(1, 12000, n).astype(float),
        "days_id_publish": -rng.integers(1, 6000, n),
        "own_car_age": np.where(own_car, rng.integers(0, 30, n), np.nan),
        "flag_mobil": np.ones(n, dtype=int),
        "flag_emp_phone": (~pensioner).astype(int),
        "occupation_type": np.where(
            pensioner,
            None,
            _pick(
                rng,
                n,
                [
                    "Laborers",
                    "Sales staff",
                    "Core staff",
                    "Managers",
                    "Drivers",
                    "High skill tech staff",
                ],
                [30, 20, 18, 14, 12, 6],
            ),
        ),
        "cnt_fam_members": (children + 1 + np.isin(status, ["Married", "Civil marriage"])).astype(
            float
        ),
        "region_rating_client": region,
        "region_rating_client_w_city": region,
        "weekday_appr_process_start": _pick(rng, n, _WEEKDAYS, [3, 3, 3, 3, 3, 2, 1]),
        "hour_appr_process_start": rng.integers(8, 20, n),
        "organization_type": np.where(
            pensioner,
            "XNA",
            _pick(
                rng,
                n,
                [
                    "Business Entity Type 3",
                    "Self-employed",
                    "Other",
                    "Medicine",
                    "Government",
                    "School",
                    "Trade: type 7",
                ],
                [30, 18, 16, 10, 9, 9, 8],
            ),
        ),
        "ext_source_1": np.round(_sigmoid(0.9 * quality + rng.normal(0, 0.7, n)), 6),
        "ext_source_2": np.round(_sigmoid(1.1 * quality + rng.normal(0.2, 0.6, n)), 6),
        "ext_source_3": np.round(_sigmoid(1.0 * quality + rng.normal(0, 0.7, n)), 6),
        "days_last_phone_change": -rng.integers(0, 3000, n).astype(float),
        "application_date": [synthetic_application_date(int(i)) for i in ids],
    }
    for name in ("flag_work_phone", "flag_phone", "flag_email", "flag_cont_mobile"):
        data[name] = (rng.random(n) < 0.3).astype(int)
    for name, kind in TABLES["applications"]:
        if name.startswith(("reg_", "live_")) and kind == "i":
            data[name] = (rng.random(n) < 0.08).astype(int)
        elif name.endswith(("_avg", "_mode", "_medi")) and kind == "f":
            data[name] = np.where(rng.random(n) < 0.55, np.nan, np.round(rng.beta(2, 8, n), 4))
        elif name.startswith("flag_document_"):
            share = 0.7 if name == "flag_document_3" else 0.01
            data[name] = (rng.random(n) < share).astype(int)
        elif name.startswith("amt_req_credit_bureau_"):
            data[name] = rng.poisson(0.3, n).astype(float)
        elif name.endswith("_social_circle"):
            data[name] = rng.poisson(0.2 if name.startswith("def") else 1.4, n).astype(float)
    data["fondkapremont_mode"] = _pick(rng, n, [None, "reg oper account"], [7, 3])
    data["housetype_mode"] = _pick(rng, n, [None, "block of flats"], [5, 5])
    data["wallsmaterial_mode"] = _pick(rng, n, [None, "Panel", "Stone, brick"], [5, 3, 2])
    data["emergencystate_mode"] = _pick(rng, n, [None, "No", "Yes"], [48, 51, 1])
    return _frame("applications", data, n)


def _default_flag(
    config: GeneratorConfig,
    rng: np.random.Generator,
    apps: pd.DataFrame,
    history: dict[str, pd.DataFrame],
) -> np.ndarray:
    ids = apps["sk_id_curr"].astype("int64")
    ext = apps[["ext_source_1", "ext_source_2", "ext_source_3"]].mean(axis=1).to_numpy()
    annuity_ratio = (apps["amt_annuity"] / apps["amt_income_total"]).to_numpy()
    credit_ratio = (apps["amt_credit"] / apps["amt_income_total"]).to_numpy()
    inst = history["installments_payments"]
    late = (inst["days_entry_payment"] > inst["days_instalment"]).groupby(inst["sk_id_curr"])
    late_rate = late.mean().reindex(ids, fill_value=0.0).to_numpy(dtype=float)
    bureau = history["bureau"]
    overdue = (bureau["amt_credit_sum_overdue"] > 0).groupby(bureau["sk_id_curr"]).any()
    has_overdue = overdue.reindex(ids, fill_value=False).to_numpy(dtype=float)
    score = (
        -5.0 * (ext - 0.5)
        + 5.0 * (annuity_ratio - 0.2)
        + 0.12 * np.minimum(credit_ratio, 10)
        + 2.5 * late_rate
        + 0.7 * has_overdue
    )
    low, high = -20.0, 20.0
    for _ in range(50):  # intercept that yields the configured mean default probability
        mid = (low + high) / 2
        low, high = (
            (mid, high) if _sigmoid(score + mid).mean() < config.default_rate else (low, mid)
        )
    return (rng.random(len(ids)) < _sigmoid(score + low)).astype(int)


def _future_rows(
    table: str, frame: pd.DataFrame, rng: np.random.Generator, count: int
) -> pd.DataFrame:
    """Records dated after the application, with alarming values so that any leak is visible."""
    rows = frame.iloc[np.sort(rng.choice(len(frame), count, replace=False))].copy()
    days = rng.integers(1, 300, count)
    if table == "bureau":
        rows["days_credit"] = days
        rows["sk_id_bureau"] = rows["sk_id_curr"] * 100 + 50 + rows.groupby("sk_id_curr").cumcount()
        rows["credit_active"] = "Active"
        rows["amt_credit_sum"] = 9_999_999.0
        rows["amt_credit_sum_overdue"] = 999_999.0
    elif table == "previous_applications":
        rows["days_decision"] = days
        rows["sk_id_prev"] = rows["sk_id_curr"] * 100 + 50 + rows.groupby("sk_id_curr").cumcount()
        rows["name_contract_status"] = "Refused"
    elif table == "installments_payments":
        rows["days_instalment"] = days.astype(float)
        rows["days_entry_payment"] = days.astype(float) + 30
        rows["amt_payment"] = 1.0
    else:
        rows["months_balance"] = 1 + np.arange(count) % 1000
        if "sk_dpd" in rows:
            rows["sk_dpd"] = 999
        if "amt_balance" in rows:
            rows["amt_balance"] = 9_999_999.0
    return rows.drop_duplicates()


def _inject_nulls(
    config: GeneratorConfig,
    rng: np.random.Generator,
    frames: dict[str, pd.DataFrame],
) -> dict[str, int]:
    targets = {
        "applications": [
            "ext_source_1",
            "ext_source_2",
            "ext_source_3",
            "amt_annuity",
            "amt_goods_price",
            "occupation_type",
            "cnt_fam_members",
        ],
        "bureau": ["amt_credit_sum_debt"],
        "installments_payments": ["amt_payment"],
    }
    counts: dict[str, int] = {}
    for table, columns in targets.items():
        frame = frames[table]
        for column in columns:
            mask = (rng.random(len(frame)) < config.null_rate) & frame[column].notna()
            frame.loc[mask, column] = None if frame[column].dtype == object else np.nan
            counts[f"{table}.{column}"] = int(mask.sum())
    return counts


def build_shard(config: GeneratorConfig, index: int) -> Shard:
    rng = np.random.default_rng([config.seed, index])
    start, stop = shard_bounds(config, index)
    ids = np.arange(100_001 + start, 100_001 + stop)
    quality = rng.normal(0, 1, len(ids))

    apps = _applications(config, rng, ids, quality)
    bureau = _bureau(rng, ids, quality)
    previous = _previous(rng, ids, quality)
    history = {
        "bureau": bureau,
        "bureau_balance": _bureau_balance(rng, bureau),
        "previous_applications": previous,
        **_servicing(rng, previous, pd.Series(quality, index=ids)),
    }
    target = pd.array(_default_flag(config, rng, apps, history), dtype="Int64")
    target[rng.random(len(ids)) < config.unlabelled_rate] = pd.NA
    apps["target"] = target

    frames = {"applications": apps, **history}
    null_cells = _inject_nulls(config, rng, frames)
    late: dict[str, pd.DataFrame] = {}
    injected: dict[str, dict[str, int]] = {
        "null_cells": null_cells,
        "duplicates": {},
        "late_rows": {},
        "future_rows": {},
        "other": {
            "sentinel_days_employed": int((apps["days_employed"] == SENTINEL_DAYS_EMPLOYED).sum()),
            "unlabelled": int(apps["target"].isna().sum()),
            "defaults": int(apps["target"].sum()),
        },
    }
    for table in TABLES:
        frame = frames[table]
        if table in HISTORY_TABLES:
            future = _future_rows(table, frame, rng, round(config.future_rate * len(frame)))
            is_late = rng.random(len(frame)) < config.late_rate
            late[table] = frame[is_late]
            frame = pd.concat([frame[~is_late], future], ignore_index=True)
            injected["late_rows"][table] = int(is_late.sum())
            injected["future_rows"][table] = len(future)
        copies = round(config.duplicate_rate * len(frame))
        picked = np.sort(rng.choice(len(frame), copies, replace=False))
        frames[table] = pd.concat([frame, frame.iloc[picked]], ignore_index=True)
        injected["duplicates"][table] = copies
    return Shard(main=frames, late=late, injected=injected)
