"""Run the DAGs for real with ``dag.test()``: data path on PostgreSQL, ML calls on a fake CLI."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import psycopg
import pytest
import yaml
from conftest import DATA_PYTHON, ML_PYTHON, ROOT

QUESTIONS = yaml.safe_load((ROOT / "data_platform/bi/metabase/dashboard.yaml").read_text())[
    "questions"
]


def states(run) -> dict[str, str]:
    return {ti.task_id: str(ti.state) for ti in run.get_task_instances()}


@pytest.fixture(scope="module")
def lake(tmp_path_factory, warehouse) -> Path:
    """A generated landing batch plus the environment the data DAGs read."""
    base = tmp_path_factory.mktemp("lake")
    subprocess.run(
        [DATA_PYTHON, "-m", "data_platform.generation", "--rows", "1500", "--seed", "7"]
        + ["--out", str(base / "landing/batch-1")],
        cwd=ROOT,
        check=True,
    )
    return base


def data_environment(lake: Path, warehouse: dict[str, str]) -> dict[str, str]:
    return warehouse | {
        "LANDING_URI": str(lake / "landing"),
        "SNAPSHOT_URI": str(lake / "snapshots"),
    }


@pytest.fixture
def data_env(monkeypatch, lake, warehouse) -> None:
    for name, value in data_environment(lake, warehouse).items():
        monkeypatch.setenv(name, value)


@pytest.fixture
def fake_ml(tmp_path, monkeypatch):
    """Stand-in ML interpreter: records its arguments and prints the requested drift verdict."""
    calls = tmp_path / "calls.jsonl"
    script = tmp_path / "python"
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"open({str(calls)!r}, 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "print('loading model')\n"
        "print(json.dumps({'drifted': os.environ['FAKE_DRIFTED'] == '1'}))\n"
    )
    script.chmod(0o755)
    monkeypatch.setenv("ML_PYTHON", str(script))

    def recorded() -> list[list[str]]:
        return [json.loads(line) for line in calls.read_text().splitlines()]

    return recorded


def connect(env: dict[str, str]) -> psycopg.Connection:
    """The application database."""
    return psycopg.connect(
        host=env["APP_DB_HOST"],
        port=env["APP_DB_PORT"],
        user=env["APP_DB_USER"],
        dbname=env["APP_DB_NAME"],
    )


def query(env: dict[str, str], sql: str) -> list[list]:
    """The ClickHouse warehouse, over its HTTP interface."""
    url = f"http://{env['CLICKHOUSE_HOST']}:{env['CLICKHOUSE_PORT']}/?default_format=JSONCompact"
    with urllib.request.urlopen(url, data=sql.encode(), timeout=60) as response:
        body = response.read()
    return json.loads(body)["data"] if body else []


def count(env: dict[str, str], table: str) -> int:
    return int(query(env, f"SELECT count() FROM {table}")[0][0])


@pytest.fixture(scope="module")
def built_warehouse(dagbag, airflow_db, lake, warehouse) -> dict[str, str]:
    """dp1 -> dp2 -> dp3 run once; returns the final state of each DAG run."""
    results = {}
    # The stream tables belong to the streaming pipeline; one dashboard card reads them.
    for statement in (ROOT / "data_platform/streaming/sql/stream.sql").read_text().split(";\n"):
        if statement.strip():
            query(warehouse, statement)
    # One change as the sink connector writes it (`updated` is the Flink job's ISO-8601 UTC).
    query(
        warehouse,
        "INSERT INTO stream.bureau_merged (sk_id_bureau, months_balance, updated, source_lsn) "
        "VALUES (1, 0, '2025-06-30T12:00:00+00:00', 1)",
    )
    with pytest.MonkeyPatch.context() as monkeypatch:
        for name, value in data_environment(lake, warehouse).items():
            monkeypatch.setenv(name, value)
        for dag_id, conf in (
            ("dp1_landing_to_bronze", {"batch_id": "batch-1"}),
            ("dp2_bronze_to_gold", None),
            ("dp3_training_snapshot", None),
        ):
            run = dagbag.dags[dag_id].test(run_conf=conf)
            assert run.state == "success", (dag_id, states(run))
            results[dag_id] = run.state
    return results


def test_landing_to_snapshot(built_warehouse, lake, warehouse):
    applications = count(warehouse, "bronze.applications")
    assert applications >= 1500
    assert 0 < count(warehouse, "gold.feat_applicant_credit") <= applications
    assert count(warehouse, "gold.metric_daily") > 0
    with connect(warehouse) as conn:
        [(served,)] = conn.execute("SELECT count(*) FROM serving.metric_daily").fetchall()
        assert served == count(warehouse, "gold.metric_daily")
        [(views,)] = conn.execute("SELECT count(*) FROM feast.feature_views").fetchall()
        assert views == 3
    # Every applicant in gold has an entry in the online store.
    port = warehouse["FEAST_REDIS_URL"].rsplit(":", 1)[1].split("/")[0]
    keys = subprocess.run(
        ["redis-cli", "-p", port, "dbsize"], capture_output=True, text=True, check=True
    )
    assert int(keys.stdout) == count(warehouse, "gold.feat_applicant_credit")
    [manifest] = (lake / "snapshots").glob("*/manifest.json")
    files = json.loads(manifest.read_text())["files"]
    assert files["train.parquet"]["rows"] > files["test.parquet"]["rows"] > 0


@pytest.mark.parametrize("question", QUESTIONS, ids=lambda q: q["name"])
def test_dashboard_question_returns_data(built_warehouse, warehouse, question):
    rows = query(warehouse, question["sql"])
    assert rows
    assert all(value is not None for value in rows[0])


def test_missing_batch_skips_the_load(dagbag, airflow_db, data_env):
    run = dagbag.dags["dp1_landing_to_bronze"].test(run_conf={"batch_id": "not-delivered"})
    assert run.state == "success"
    assert states(run)["load_bronze"] == "skipped"


@pytest.mark.parametrize("drifted", [False, True])
def test_retraining_is_submitted_only_on_drift(dagbag, airflow_db, fake_ml, monkeypatch, drifted):
    monkeypatch.setenv("FAKE_DRIFTED", "1" if drifted else "0")
    run = dagbag.dags["model_monitoring"].test(
        run_conf={"window_days": 3, "snapshot_uri": "s3://credit-lake/snapshots/training/abc"}
    )
    assert run.state == "success", states(run)
    calls = fake_ml()
    assert calls[0][:2] == ["-m", "ai_platform.ml.monitoring"]
    assert calls[0][2::2] == ["--window-start", "--window-end"]
    assert calls[0][3] < calls[0][5]
    if drifted:
        assert calls[1] == [
            "-m",
            "ai_platform.ml.pipelines.submit",
            "run",
            "--snapshot-uri",
            "s3://credit-lake/snapshots/training/abc",
        ]
        assert states(run)["no_retraining"] == "skipped"
    else:
        assert len(calls) == 1
        assert states(run)["submit_retraining"] == "skipped"


def test_policy_ingestion_indexes_the_corpus_once(dagbag, airflow_db, app_db, monkeypatch):
    for name, value in app_db.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("EMBEDDINGS_BACKEND", "hashing")
    dag = dagbag.dags["rag_policy_ingestion"]
    snapshot = "SELECT chunk_id, created_at FROM rag.document_chunks ORDER BY chunk_id"

    def index() -> list[tuple]:
        run = dag.test()
        assert run.state == "success", states(run)
        with connect(app_db) as conn:
            return conn.execute(snapshot).fetchall()

    chunks = index()
    assert chunks
    assert index() == chunks  # unchanged documents are neither duplicated nor rewritten
    with connect(app_db) as conn:
        [(model,)] = conn.execute("SELECT embedding_model FROM rag.corpus_state").fetchall()
    assert model == "local-hashing-v1"


@pytest.fixture
def s3(monkeypatch):
    """An S3 API (moto) with the lake bucket, as seen by the data CLIs."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = subprocess.Popen(
        [str(Path(DATA_PYTHON).with_name("moto_server")), "-H", "127.0.0.1", "-p", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        url = f"http://127.0.0.1:{port}"
        for name, value in {
            "S3_ENDPOINT_URL": url,
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "LAKE_BUCKET": "credit-lake",
        }.items():
            monkeypatch.setenv(name, value)
        for _ in range(100):
            try:
                urllib.request.urlopen(urllib.request.Request(f"{url}/credit-lake", method="PUT"))
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("moto_server did not start")
        yield url
    finally:
        server.terminate()
        server.wait()


def test_seeded_s3_batches_are_picked_up_by_dp1(dagbag, airflow_db, warehouse, s3, monkeypatch):
    for name, value in warehouse.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("LANDING_URI", raising=False)  # the default is the lake bucket
    seeded = subprocess.run(
        [DATA_PYTHON, str(ROOT / "infra/docker/seed.py"), "--batch-id", "s3-batch"]
        + ["--rows", "300", "--seed", "11"],
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(seeded.stdout.splitlines()[-1]) == {"batches": ["s3-batch", "s3-batch-late"]}
    for batch_id in ("s3-batch", "s3-batch-late"):
        run = dagbag.dags["dp1_landing_to_bronze"].test(run_conf={"batch_id": batch_id})
        assert states(run)["load_bronze"] == "success", states(run)
    with connect(warehouse) as conn:
        loaded = dict(
            conn.execute(
                "SELECT batch_id, row_counts FROM ops.ingestion_batches "
                "WHERE batch_id LIKE 's3-%%'",
            ).fetchall()
        )
    assert set(loaded) == {"s3-batch", "s3-batch-late"}
    assert all(sum(counts.values()) > 0 for counts in loaded.values()), loaded


def test_monitoring_dag_runs_the_real_ml_cli(dagbag, airflow_db, app_db, tmp_path, monkeypatch):
    """With no champion model the real CLI reports no drift, so nothing is submitted."""
    for name, value in app_db.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path}/mlflow.db")
    monkeypatch.setenv("ML_PYTHON", ML_PYTHON)
    run = dagbag.dags["model_monitoring"].test()
    assert run.state == "success", states(run)
    assert states(run)["submit_retraining"] == "skipped"
    assert states(run)["no_retraining"] == "success"


def test_real_submit_cli_accepts_the_arguments_of_the_retraining_task():
    code = (
        "from ai_platform.ml.pipelines.submit import parse_args; "
        "a = parse_args(['run', '--snapshot-uri', 's3://b/s']); "
        "print(a.command, a.snapshot_uri, a.host, a.namespace)"
    )
    env = os.environ | {
        "PYTHONPATH": str(ROOT),
        "KFP_ENDPOINT": "http://kfp",
        "KFP_NAMESPACE": "ns",
    }
    output = subprocess.run(
        [ML_PYTHON, "-c", code], cwd=ROOT, env=env, check=True, capture_output=True, text=True
    ).stdout
    assert output.split()[-4:] == ["run", "s3://b/s", "http://kfp", "ns"]


def test_catalog_dag_produces_dbt_artifacts_before_ingesting_them(
    dagbag, airflow_db, built_warehouse, warehouse, tmp_path, monkeypatch
):
    """Real dbt docs generate and test through the DAG; the OpenMetadata processes are stand-ins."""
    for name, value in warehouse.items():
        monkeypatch.setenv(name, value)
    calls = tmp_path / "calls.jsonl"
    stub = (
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        "record = {'argv': sys.argv[1:]}\n"
        "record['airflow_db'] = os.environ.get('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN')\n"
        "artifacts = os.environ.get('DBT_ARTIFACTS_DIR')\n"
        "if artifacts and sys.argv[-1].endswith('dbt.yaml'):\n"
        "    root = pathlib.Path(artifacts)\n"
        "    results = json.loads((root / 'run_results.json').read_text())['results']\n"
        "    record['statuses'] = sorted({r['status'] for r in results})\n"
        "    record['catalog'] = len(json.loads((root / 'catalog.json').read_text())['nodes'])\n"
        f"open({str(calls)!r}, 'a').write(json.dumps(record) + '\\n')\n"
    )
    for name in ("python", "metadata"):
        (tmp_path / name).write_text(stub)
        (tmp_path / name).chmod(0o755)
    monkeypatch.setenv("OM_PYTHON", str(tmp_path / "python"))

    for name in ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_CONNECT_URL", "FLINK_REST_URL"):
        monkeypatch.delenv(name, raising=False)

    run = dagbag.dags["openmetadata_ingestion"].test()
    assert run.state == "success", states(run)
    skipped = {task for task, state in states(run).items() if state == "skipped"}
    assert skipped == {"kafka", "kafka_connect", "flink", "stream_lineage"}
    records = [json.loads(line) for line in calls.read_text().splitlines()]
    [dbt] = [r for r in records if "statuses" in r]
    assert dbt["statuses"] == ["pass"]
    assert dbt["catalog"] > 10
    # The Airflow connector imports `airflow`, which needs a URL that SQLAlchemy can parse.
    [airflow] = [r for r in records if r["argv"][-1].endswith("airflow.yaml")]
    assert airflow["airflow_db"].startswith("sqlite:///")
    order = [Path(r["argv"][-1]).stem for r in records]
    assert order[:2] == ["clickhouse_metadata", "app_postgres_metadata"]
    assert order.index("dbt") < order.index("clickhouse_lineage")
