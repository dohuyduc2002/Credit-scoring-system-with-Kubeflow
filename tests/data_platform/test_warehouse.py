"""End to end against ClickHouse and PostgreSQL. Tests run in file order; the last adds data."""

import json
import shutil
import threading
import uuid
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_platform import db
from data_platform.contracts import FEATURE_CONTRACT, all_contracts, load_contract
from data_platform.contracts.validate import violations
from data_platform.generation.schema import TABLES
from data_platform.ingestion import load as loader
from data_platform.ingestion.load import LoadError, load
from data_platform.ingestion.metrics import publish_metrics, run_dbt_tool
from data_platform.ingestion.serving import PublishError, publish_serving
from data_platform.ingestion.snapshot import export_snapshot
from data_platform.manifest import sha256_file, write_manifest


def query(statement: str) -> list[tuple]:
    """Run a query on the ClickHouse warehouse."""
    return db.clickhouse().query(statement).result_rows


def app_query(statement: str, *parameters) -> list[tuple]:
    with db.app_connect() as conn:
        return conn.execute(statement, parameters or None).fetchall()


def counts(schema: str) -> dict[str, int]:
    return {t: query(f"SELECT count() FROM {schema}.{t}")[0][0] for t in TABLES}


def source(landing: Path, table: str) -> pd.DataFrame:
    """Every delivered row of a table (main and late batch), exact duplicates removed."""
    paths = [landing / f"{table}.parquet", landing / "late" / f"{table}.parquet"]
    return pd.concat(
        [pd.read_parquet(p) for p in paths if p.exists()]
    ).drop_duplicates()


def test_loading_the_same_batch_again_changes_nothing(warehouse):
    before = counts("bronze")
    assert load(str(warehouse), "main")["status"] == "skipped"
    assert counts("bronze") == before
    with pytest.raises(LoadError, match="different content"):
        load(str(warehouse / "late"), "main")


def test_a_bad_batch_leaves_nothing_behind(warehouse, tmp_path):
    before = counts("bronze")
    shutil.copytree(warehouse / "late", tmp_path, dirs_exist_ok=True)
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    manifest["tables"]["credit_card_balance"]["rows"] += (
        1  # fails after other tables are copied
    )
    write_manifest(tmp_path / "manifest.json", manifest)
    with pytest.raises(LoadError, match="expected"):
        load(str(tmp_path), "broken")
    with (tmp_path / "bureau.parquet").open("ab") as handle:
        handle.write(b"x")
    with pytest.raises(LoadError, match="sha256"):
        load(str(tmp_path), "corrupt")
    assert counts("bronze") == before
    assert app_query("SELECT count(*) FROM ops.ingestion_batches")[0][0] == 2
    assert query("SELECT count() FROM system.tables WHERE name LIKE '_staging%'") == [
        (0,)
    ]


class Interrupted(RuntimeError):
    pass


def test_an_interrupted_load_is_simply_run_again(warehouse, monkeypatch):
    before = counts("bronze")
    delivered = json.loads((warehouse / "late" / "manifest.json").read_text())["tables"]
    connect = db.clickhouse

    def dies_after_two_partitions():
        client = connect()
        command, replaced = client.command, []

        def flaky(statement, *args, **kwargs):
            if "REPLACE PARTITION" in statement:
                if len(replaced) == 2:
                    raise Interrupted
                replaced.append(statement)
            return command(statement, *args, **kwargs)

        client.command = flaky
        return client

    ledger = "SELECT count(*) FROM ops.ingestion_batches WHERE batch_id = 'retry'"
    try:
        with monkeypatch.context() as patch:
            patch.setattr(loader.db, "clickhouse", dies_after_two_partitions)
            with pytest.raises(Interrupted):
                load(str(warehouse / "late"), "retry")
        partial = counts("bronze")
        assert sum(partial[t] > before[t] for t in TABLES) == 2  # half loaded ...
        assert app_query(ledger) == [(0,)]  # ... and not recorded as done

        assert load(str(warehouse / "late"), "retry")["status"] == "loaded"
        after = counts("bronze")
        assert {t: after[t] - before[t] for t in TABLES} == {
            t: delivered.get(t, {"rows": 0})["rows"] for t in TABLES
        }  # the two partitions that had made it were replaced, not appended to
        assert app_query(ledger) == [(1,)]
    finally:
        for table in TABLES:
            db.clickhouse().command(
                f"ALTER TABLE bronze.{table} DROP PARTITION 'retry'"
            )
        with db.app_connect() as conn:
            conn.execute("DELETE FROM ops.ingestion_batches WHERE batch_id = 'retry'")


def test_bad_batch_ids_and_null_keys_are_rejected(warehouse, tmp_path):
    with pytest.raises(LoadError, match="batch id"):
        load(str(warehouse), "x' OR 1")
    apps = pq.read_table(warehouse / "applications.parquet").slice(0, 1)
    apps = apps.set_column(0, "sk_id_curr", pa.array([None], pa.int64()))
    pq.write_table(apps, tmp_path / "applications.parquet")
    write_manifest(tmp_path / "manifest.json", {"tables": {"applications": {
        "file": "applications.parquet", "rows": 1,
        "sha256": sha256_file(tmp_path / "applications.parquet")}}})  # fmt: skip
    with pytest.raises(LoadError, match="null values in key columns"):
        load(str(tmp_path), "nullkey")


def test_silver_removes_exactly_the_injected_duplicates(warehouse):
    injected = json.loads((warehouse / "manifest.json").read_text())["injected"][
        "duplicates"
    ]
    bronze, silver = counts("bronze"), counts("silver")
    assert {t: bronze[t] - silver[t] for t in TABLES} == injected
    assert (
        query("SELECT count() FROM silver.applications WHERE days_employed = 365243")[
            0
        ][0]
        == 0
    )


def _oracle(landing: Path) -> pd.DataFrame:
    """The features recomputed with pandas from the delivered files."""
    apps = source(landing, "applications").set_index("sk_id_curr").sort_index()
    out = pd.DataFrame(index=apps.index)
    out["age_years"] = -apps["days_birth"] / 365.25
    out["employed_years"] = -apps["days_employed"].replace(365243, np.nan) / 365.25
    out["ext_source_mean"] = apps[
        ["ext_source_1", "ext_source_2", "ext_source_3"]
    ].mean(axis=1)
    out["credit_income_ratio"] = apps["amt_credit"] / apps["amt_income_total"]
    out["annuity_income_ratio"] = apps["amt_annuity"] / apps["amt_income_total"]
    out["credit_goods_ratio"] = apps["amt_credit"] / apps["amt_goods_price"]

    bureau = source(landing, "bureau").query("days_credit <= 0")
    grouped = bureau.groupby("sk_id_curr")
    out["bureau_loan_count"] = grouped.size()
    out["bureau_active_count"] = bureau["credit_active"].eq("Active").groupby(
        bureau["sk_id_curr"]).sum()  # fmt: skip
    for feature, column in (("bureau_credit_sum", "amt_credit_sum"),
                            ("bureau_debt_sum", "amt_credit_sum_debt"),
                            ("bureau_overdue_sum", "amt_credit_sum_overdue")):  # fmt: skip
        out[feature] = grouped[column].sum()
    out["bureau_days_credit_max"] = grouped["days_credit"].max()

    prev = source(landing, "previous_applications").query("days_decision <= 0")
    status = prev["name_contract_status"]
    out["prev_application_count"] = prev.groupby("sk_id_curr").size()
    out["prev_refused_count"] = status.eq("Refused").groupby(prev["sk_id_curr"]).sum()
    out["prev_approved_rate"] = status.eq("Approved").groupby(prev["sk_id_curr"]).mean()

    inst = source(landing, "installments_payments")
    inst = inst[(inst["days_instalment"] <= 0) & ~(inst["days_entry_payment"] > 0)]
    late = (inst["days_entry_payment"] > inst["days_instalment"]).astype(float)
    late[inst["days_entry_payment"].isna()] = np.nan
    out["inst_late_payment_rate"] = late.groupby(inst["sk_id_curr"]).mean()
    ratio = inst["amt_payment"] / inst["amt_instalment"]
    out["inst_payment_ratio_mean"] = ratio.groupby(inst["sk_id_curr"]).mean()

    pos = source(landing, "pos_cash_balance").query("months_balance <= 0")
    out["pos_dpd_max"] = pos.groupby("sk_id_curr")["sk_dpd"].max()
    cards = source(landing, "credit_card_balance").query("months_balance <= 0")
    usage = cards["amt_balance"] / cards["amt_credit_limit_actual"]
    out["cc_utilization_avg"] = usage.groupby(cards["sk_id_curr"]).mean()

    zero_if_missing = [c for c in out if c.startswith(("bureau_", "prev_"))
                       and c not in ("bureau_days_credit_max", "prev_approved_rate")]  # fmt: skip
    out[zero_if_missing] = out[zero_if_missing].fillna(0)
    return out.astype(float)


def test_point_in_time_features_match_an_independent_oracle(warehouse):
    expected = _oracle(warehouse)
    columns = ", ".join(expected.columns)
    rows = query(
        f"SELECT sk_id_curr, {columns} FROM gold.feat_applicant_credit ORDER BY 1"
    )
    actual = pd.DataFrame(rows, columns=["sk_id_curr", *expected.columns]).set_index(
        "sk_id_curr"
    )
    pd.testing.assert_frame_equal(
        actual.astype(float), expected, check_index_type=False, rtol=1e-9
    )


def test_warehouse_matches_every_contract_and_the_validator_notices_drift(warehouse):
    client = db.clickhouse()
    assert [v for c in all_contracts() for v in violations(client, c)] == []
    broken = load_contract(FEATURE_CONTRACT)
    broken["columns"][4]["type"] = "text"
    broken["columns"][3]["nullable"] = False
    broken["columns"].append({"name": "nope", "type": "text", "nullable": True})
    found = violations(client, broken)
    assert any("amt_income_total: type" in v for v in found)
    assert any("target: nullable=True" in v for v in found)
    assert any("nope: missing column" in v for v in found)


_PUBLISHED = (
    "SELECT metric_name, metric_date, dimension_name, dimension_value, metric_value "
    "FROM gold.metric_daily ORDER BY 1, 2, 3, 4"
)


def test_published_metrics_match_direct_sql(warehouse):
    publish_metrics()
    published = query(_PUBLISHED)
    publish_metrics()
    assert query(_PUBLISHED) == published
    direct = dict(
        query("SELECT application_date, avg(target) FROM gold.fct_applications "
              "WHERE target IS NOT NULL GROUP BY 1")
    )  # fmt: skip
    rates = {r[1]: r[4] for r in published if r[0] == "default_rate" and r[2] == "all"}
    assert rates == pytest.approx(direct)
    assert (
        sum(r[4] for r in published if r[0] == "application_count" and r[2] == "all")
        == 600
    )
    cumulative = [r for r in published if r[0] == "cumulative_credit_amount"]
    assert max(r[1] for r in cumulative) == max(direct)  # not the end of the time spine
    assert cumulative[-1][4] == pytest.approx(
        query("SELECT sum(amt_credit) FROM gold.fct_applications")[0][0]
    )
    assert query(
        "SELECT count() FROM system.tables WHERE name LIKE '_metric_daily%'"
    ) == [(0,)]


_DAILY = (
    "SELECT metric_name, metric_date, dimension_name, dimension_value, metric_value"
)


def test_serving_copy_is_exact_atomic_and_keeps_grants(warehouse):
    publish_metrics()
    # A metric with no value for a day must arrive as NULL, not 0.
    db.clickhouse().command(
        "INSERT INTO gold.metric_daily (metric_name, metric_date, dimension_name, "
        "dimension_value, metric_value) VALUES ('empty_day', '2024-01-01', 'all', 'all', NULL)"
    )
    rows = query("SELECT count() FROM gold.metric_daily")[0][0]
    assert publish_serving() == {"metric_daily": rows}
    served = app_query(f"{_DAILY} FROM serving.metric_daily ORDER BY 1, 2, 3, 4")
    assert served == query(_PUBLISHED)
    assert [r[4] for r in served if r[0] == "empty_day"] == [None]

    role = f"reader_{uuid.uuid4().hex[:8]}"
    with db.app_connect(autocommit=True) as conn:
        conn.execute(f"CREATE ROLE {role}")
        conn.execute(f"GRANT SELECT ON serving.metric_daily TO {role}")
    seen: set[int] = set()
    done = threading.Event()

    def read() -> None:
        with db.app_connect(autocommit=True) as conn:
            while not done.is_set():
                seen.add(
                    conn.execute(
                        "SELECT count(*) FROM serving.metric_daily"
                    ).fetchone()[0]
                )

    reader = threading.Thread(target=read)
    reader.start()
    try:
        for _ in range(3):
            publish_serving()
    finally:
        done.set()
        reader.join()
    assert seen == {rows}  # never empty, never half written
    assert app_query(
        "SELECT has_table_privilege(%s, 'serving.metric_daily', 'select')", role
    ) == [(True,)]


def test_an_empty_source_leaves_serving_unchanged(warehouse):
    publish_metrics()
    publish_serving()
    rows = app_query("SELECT count(*) FROM serving.metric_daily")
    db.clickhouse().command("TRUNCATE TABLE gold.metric_daily")
    with pytest.raises(PublishError, match="empty"):
        publish_serving()
    assert app_query("SELECT count(*) FROM serving.metric_daily") == rows
    publish_metrics()


def test_features_are_usable_as_a_point_in_time_source(warehouse):
    table = "database = 'gold' AND table = 'feat_applicant_credit'"
    assert query("SELECT sorting_key FROM system.tables WHERE database = 'gold' "
                 "AND name = 'feat_applicant_credit'") == [("sk_id_curr, event_timestamp",)]  # fmt: skip
    types = dict(query(f"SELECT name, type FROM system.columns WHERE {table}"))
    for name in ("sk_id_curr", "event_timestamp", "created_at"):
        assert not types[name].startswith("Nullable"), name


def test_snapshot_is_chronological_complete_and_reproducible(warehouse, tmp_path):
    manifest = export_snapshot(str(tmp_path))
    directory = Path(manifest["location"])
    parts = {n: pq.read_table(directory / f"{n}.parquet").to_pandas()
             for n in ("train", "validation", "test", "score")}  # fmt: skip
    names = [c["name"] for c in load_contract(FEATURE_CONTRACT)["columns"]]
    for name, frame in parts.items():
        assert list(frame.columns) == names
        meta = manifest["files"][f"{name}.parquet"]
        assert (meta["rows"], meta["sha256"]) == (
            len(frame), sha256_file(directory / f"{name}.parquet")
        )  # fmt: skip
    train, validation, test = parts["train"], parts["validation"], parts["test"]
    assert train.event_timestamp.max() < validation.event_timestamp.min()
    assert validation.event_timestamp.max() < test.event_timestamp.min()
    assert parts["score"].target.isna().all()
    labelled = len(train) + len(validation) + len(test)
    assert labelled + len(parts["score"]) == 600
    assert len(train) / labelled == pytest.approx(0.70, abs=0.02)
    assert len(test) / labelled == pytest.approx(0.15, abs=0.02)
    assert export_snapshot(str(tmp_path)) == manifest
    # New data parts and a different merge state must not change a single bit of the features.
    run_dbt_tool("dbt", "build", "--select", "feat_applicant_credit")
    for table in ("silver.bureau", "gold.fct_bureau_credits", "gold.fct_installments"):
        db.clickhouse().command(f"OPTIMIZE TABLE {table} FINAL")
    run_dbt_tool("dbt", "build", "--select", "feat_applicant_credit")
    assert export_snapshot(str(tmp_path))["snapshot_id"] == manifest["snapshot_id"]


def test_snapshot_and_load_work_against_s3(warehouse, monkeypatch):
    from moto.server import ThreadedMotoServer

    server = ThreadedMotoServer(port=0)
    server.start()
    try:
        _, port = server.get_host_and_port()
        endpoint = f"http://127.0.0.1:{port}"
        monkeypatch.setenv("S3_ENDPOINT_URL", endpoint)
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
        monkeypatch.setenv("LAKE_BUCKET", "credit-lake")
        from pyarrow import fs

        s3 = fs.S3FileSystem(endpoint_override=f"127.0.0.1:{port}", scheme="http",
                             allow_bucket_creation=True)  # fmt: skip
        s3.create_dir("credit-lake")
        for path in (warehouse / "late").iterdir():
            with s3.open_output_stream(f"credit-lake/landing/late/{path.name}") as out:
                out.write(path.read_bytes())
        # Same content under the same batch id, read from another place, is still a no-op.
        assert load("s3://credit-lake/landing/late", "late")["status"] == "skipped"
        manifest = export_snapshot()
        assert manifest["location"].startswith("s3://credit-lake/snapshots/training/")
        info = s3.get_file_info(
            manifest["location"].removeprefix("s3://") + "/train.parquet"
        )
        assert info.size > 0
    finally:
        server.stop()


def test_a_changed_applicant_gets_a_new_scd2_version(warehouse, tmp_path):
    apps = pq.read_table(warehouse / "applications.parquet").slice(0, 1)
    applicant = apps["sk_id_curr"][0].as_py()
    index = apps.schema.get_field_index("amt_income_total")
    changed = apps.set_column(index, "amt_income_total", pa.array([123456.0]))
    pq.write_table(changed, tmp_path / "applications.parquet")
    write_manifest(tmp_path / "manifest.json", {"tables": {"applications": {
        "file": "applications.parquet", "rows": 1,
        "sha256": sha256_file(tmp_path / "applications.parquet")}}})  # fmt: skip
    load(str(tmp_path), "correction")
    run_dbt_tool("dbt", "build")  # includes the no-overlap test on dim_applicant

    versions = query(
        "SELECT amt_income_total, valid_from, valid_to, is_current FROM gold.dim_applicant "
        f"WHERE sk_id_curr = {applicant} ORDER BY valid_from"
    )
    assert [v[3] for v in versions] == [False, True]
    assert versions[1][0] == 123456.0
    assert versions[0][2] == versions[1][1]
    assert query(
        f"SELECT amt_income_total FROM gold.feat_applicant_credit WHERE sk_id_curr = {applicant}"
    ) == [(123456.0,)]
    assert query("SELECT count() FROM gold.fct_applications")[0][0] == 600
