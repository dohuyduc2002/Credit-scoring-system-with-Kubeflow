"""A small landing batch built to hit the places where SQL engines disagree.

The first applicants of a generated batch are rewritten: zero denominators, all-null groups,
empty history, sentinels, future-only history and a due date before 1970.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_platform.generation.schema import TABLES, arrow_schema
from data_platform.manifest import sha256_file, write_manifest

NO_HISTORY, ZERO_DENOMINATORS, ALL_NULL_HISTORY, FUTURE_ONLY, ANCIENT = range(
    100_001, 100_006
)


def _rows(table: str, *records: dict) -> pd.DataFrame:
    return pd.DataFrame(list(records), columns=[name for name, _ in TABLES[table]])


def _history() -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {
        table: [] for table in TABLES if table != "applications"
    }
    for applicant, days, months in ((ALL_NULL_HISTORY, -100, -1), (FUTURE_ONLY, 50, 2)):
        ids = {"sk_id_curr": applicant, "sk_id_prev": applicant * 100}
        out["bureau"].append(
            {
                "sk_id_curr": applicant,
                "sk_id_bureau": applicant * 100,
                "days_credit": days,
            }
        )
        out["previous_applications"].append({**ids, "days_decision": days})
        out["pos_cash_balance"].append({**ids, "months_balance": months})
        out["credit_card_balance"].append(
            {
                **ids,
                "months_balance": months,
                "amt_balance": 10.0,
                "amt_credit_limit_actual": 0,
            }
        )
        out["installments_payments"].append(
            {
                **ids,
                "num_instalment_number": 1,
                "days_instalment": float(days),
                "amt_instalment": 0.0,
            }
        )
    # Instalments due before 1970, one paid late.
    for number, paid in ((1, -24_990.0), (2, -25_000.0)):
        out["installments_payments"].append(
            {
                "sk_id_prev": ANCIENT * 100,
                "sk_id_curr": ANCIENT,
                "num_instalment_number": number,
                "days_instalment": -25_000.0,
                "days_entry_payment": paid,
                "amt_instalment": 100.0,
                "amt_payment": 33.33,
            }
        )
    return out


def write_edge_landing(source: Path, out: Path) -> Path:
    """Copy `source` (a generated batch) to `out` with the edge applicants replaced."""
    shutil.copytree(
        source, out, dirs_exist_ok=True, ignore=shutil.ignore_patterns("late")
    )
    edge = [NO_HISTORY, ZERO_DENOMINATORS, ALL_NULL_HISTORY, FUTURE_ONLY, ANCIENT]
    history = _history()
    manifest = {"source": "edge-cases", "tables": {}}
    for table in TABLES:
        frame = pd.read_parquet(out / f"{table}.parquet", dtype_backend="pyarrow")
        if table == "applications":
            frame = frame.drop_duplicates().reset_index(drop=True)
            zero = frame["sk_id_curr"] == ZERO_DENOMINATORS
            for column in ("amt_income_total", "amt_goods_price"):
                frame.loc[zero, column] = 0.0
            empty = frame["sk_id_curr"] == NO_HISTORY
            for column in ("ext_source_1", "ext_source_2", "ext_source_3", "days_employed",
                           "cnt_children", "region_rating_client"):  # fmt: skip
                frame.loc[empty, column] = None
            frame.loc[frame["sk_id_curr"] == ALL_NULL_HISTORY, "code_gender"] = "XNA"
        else:
            owner = "sk_id_curr" if "sk_id_curr" in frame else None
            if owner:
                frame = frame[~frame[owner].isin(edge)]
            if history[table]:
                extra = _rows(table, *history[table]).astype(frame.dtypes.to_dict())
                frame = pd.concat([frame, extra], ignore_index=True)
        data = pa.Table.from_pandas(
            frame, schema=arrow_schema(table), preserve_index=False
        )
        pq.write_table(data.replace_schema_metadata(None), out / f"{table}.parquet")
        manifest["tables"][table] = {
            "file": f"{table}.parquet",
            "rows": len(frame),
            "sha256": sha256_file(out / f"{table}.parquet"),
        }
    write_manifest(out / "manifest.json", manifest)
    return out
