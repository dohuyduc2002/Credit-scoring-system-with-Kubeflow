import json
from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from data_platform.db import SQL_DIR
from data_platform.generation.config import GeneratorConfig
from data_platform.generation.schema import (
    TABLES,
    bronze_ddl,
    synthetic_application_date,
)
from data_platform.generation.writer import generate
from data_platform.ingestion.kaggle import FILES, prepare_kaggle


def _files(directory: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(directory)): p.read_bytes()
        for p in directory.rglob("*")
        if p.is_file()
    }


def test_output_is_byte_identical_for_any_worker_count(config, landing, tmp_path):
    generate(config, tmp_path, workers=1)
    assert _files(tmp_path) == _files(landing)
    assert len(_files(landing)) == 15  # 7 tables + manifest, 6 late tables + manifest


def test_seed_changes_the_data(config, landing, tmp_path):
    generate(replace(config, seed=8), tmp_path)
    assert (tmp_path / "bureau.parquet").read_bytes() != (
        landing / "bureau.parquet"
    ).read_bytes()


def test_manifest_counts_match_the_injected_defects(config, landing):
    manifest = json.loads((landing / "manifest.json").read_text())
    injected = manifest["injected"]
    for table in TABLES:
        frame = pd.read_parquet(landing / f"{table}.parquet")
        assert int(frame.duplicated().sum()) == injected["duplicates"][table] > 0, table
    for table, column in (("bureau", "days_credit"), ("previous_applications", "days_decision"),
                          ("installments_payments", "days_instalment"),
                          ("pos_cash_balance", "months_balance")):  # fmt: skip
        frame = pd.read_parquet(landing / f"{table}.parquet").drop_duplicates()
        assert int((frame[column] > 0).sum()) == injected["future_rows"][table] > 0, (
            table
        )
    apps = pd.read_parquet(landing / "applications.parquet").drop_duplicates()
    assert len(apps) == config.rows
    sentinel = int((apps["days_employed"] == 365243).sum())
    assert sentinel == injected["other"]["sentinel_days_employed"] > 0
    assert int(apps["target"].isna().sum()) == injected["other"]["unlabelled"] > 0
    for key, count in injected["null_cells"].items():
        assert count > 0, key
    late = pd.read_parquet(landing / "late" / "bureau.parquet")
    assert len(late) == injected["late_rows"]["bureau"] > 0


def test_default_flag_depends_on_the_features(tmp_path):
    generate(GeneratorConfig(rows=8000, seed=1), tmp_path)
    apps = pd.read_parquet(tmp_path / "applications.parquet").drop_duplicates()
    apps = apps.dropna(subset=["target"])
    assert apps["target"].mean() == pytest.approx(0.08, abs=0.01)
    ext = apps[["ext_source_1", "ext_source_2", "ext_source_3"]].mean(axis=1)
    by_quartile = apps["target"].groupby(pd.qcut(ext, 4, labels=False)).mean()
    assert by_quartile.iloc[0] > 3 * by_quartile.iloc[3]
    inst = pd.read_parquet(tmp_path / "installments_payments.parquet").drop_duplicates()
    inst = inst[inst["days_instalment"] <= 0]
    late = (
        (inst["days_entry_payment"] > inst["days_instalment"])
        .groupby(inst["sk_id_curr"])
        .mean()
    )
    rate = apps["sk_id_curr"].map(late)
    assert (
        apps.loc[rate > 0.3, "target"].mean()
        > 1.5 * apps.loc[rate == 0, "target"].mean()
    )


def test_invalid_rates_are_rejected():
    with pytest.raises(ValueError, match="duplicate_rate"):
        GeneratorConfig(rows=10, duplicate_rate=1.5)


def test_bronze_ddl_file_matches_the_schema():
    assert (SQL_DIR / "clickhouse" / "002_bronze.sql").read_text() == bronze_ddl()
    assert len(TABLES["applications"]) == 123  # 122 Kaggle columns + application_date


def test_prepare_kaggle_accepts_upper_case_csvs(landing, tmp_path):
    source, out = tmp_path / "csv", tmp_path / "out"
    source.mkdir()
    for table, names in FILES.items():
        frame = pd.read_parquet(landing / f"{table}.parquet").drop(
            columns="application_date", errors="ignore"
        )
        frame.columns = frame.columns.str.upper()
        if table == "applications":
            # Integers written as floats, and a test file without TARGET, as Kaggle does.
            frame["CNT_CHILDREN"] = frame["CNT_CHILDREN"].astype(float)
            frame.iloc[:500].to_csv(source / names[0], index=False)
            frame.iloc[500:].drop(columns="TARGET").to_csv(
                source / names[1], index=False
            )
        else:
            frame.to_csv(source / names[0], index=False)

    manifest = prepare_kaggle(source, out)

    apps = pd.read_parquet(out / "applications.parquet")
    original = pd.read_parquet(landing / "applications.parquet")
    assert manifest["tables"]["applications"]["rows"] == len(original)
    assert apps["target"].iloc[500:].isna().all()
    assert apps["cnt_children"].tolist() == original["cnt_children"].tolist()
    assert apps["application_date"].tolist() == [
        synthetic_application_date(i) for i in original["sk_id_curr"]
    ]
    bureau = pd.read_parquet(out / "bureau.parquet")
    pd.testing.assert_frame_equal(bureau, pd.read_parquet(landing / "bureau.parquet"))
