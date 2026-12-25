"""Synthetic snapshot, one real (small) training run, a throwaway PostgreSQL and a stub feature
server (tests/features runs the real one)."""

from __future__ import annotations

import getpass
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import mlflow
import numpy as np
import pandas as pd
import pytest

from ai_platform.ml.contract import load_contract

ROOT = Path(__file__).resolve().parents[2]
TRIALS = 3
os.environ["MLFLOW_DISABLE_TELEMETRY"] = "true"


def synthetic_frame(rows: int, seed: int, shift: float = 0.0) -> pd.DataFrame:
    """Home-Credit-shaped rows with about 8% defaults and a known signal."""
    contract = load_contract()
    rng = np.random.default_rng(seed)
    data: dict[str, object] = {name: rng.normal(size=rows) for name in contract.numeric}
    for name in ("ext_source_1", "ext_source_2", "ext_source_3"):
        data[name] = rng.uniform(0, 1, rows)
    data["amt_income_total"] = rng.lognormal(11.9, 0.4, rows) * (1 + shift)
    for name in contract.categorical:
        data[name] = rng.choice(["alpha", "beta", "gamma"], rows).astype(object)
    logit = (
        -2.9
        - 3.0 * (data["ext_source_2"] - 0.5)
        - 2.0 * (data["ext_source_3"] - 0.5)
        + 0.8 * (data["name_income_type"] == "gamma")
        + 0.4 * data["credit_income_ratio"]
    )
    target = (rng.uniform(size=rows) < 1 / (1 + np.exp(-logit))).astype("int32")
    data["ext_source_1"][rng.uniform(size=rows) < 0.5] = np.nan
    data["own_car_age"][rng.uniform(size=rows) < 0.95] = np.nan  # must be filtered out
    data["occupation_type"][rng.uniform(size=rows) < 0.2] = None
    frame = pd.DataFrame(data)
    frame.insert(0, "target", target)
    frame.insert(0, "created_at", datetime(2026, 1, 1, tzinfo=UTC))
    frame.insert(0, "event_timestamp", datetime(2025, 1, 1, tzinfo=UTC))
    frame.insert(0, "sk_id_curr", np.arange(100_000, 100_000 + rows))
    return frame


def write_snapshot(directory: Path, snapshot_id: str, seed: int) -> Path:
    directory.mkdir(parents=True)
    files = {}
    for offset, (split, rows) in enumerate(
        {"train": 6000, "validation": 2000, "test": 2000}.items()
    ):
        path = directory / f"{split}.parquet"
        synthetic_frame(rows, seed + offset).to_parquet(path, index=False)
        files[path.name] = {
            "rows": rows,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
    manifest = {
        "snapshot_id": snapshot_id,
        "created_at": "2026-01-01T00:00:00+00:00",
        "contract_sha256": load_contract().sha256,
        "files": files,
        "cutoffs": {},
    }
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return directory


@pytest.fixture(scope="session")
def snapshot_dir(tmp_path_factory) -> Path:
    return write_snapshot(tmp_path_factory.mktemp("lake") / "snap-1", "snap-1", seed=1)


def _use_tracking(directory: Path) -> str:
    uri = f"sqlite:///{directory}/mlflow.db"
    os.environ["MLFLOW_TRACKING_URI"] = uri
    mlflow.set_tracking_uri(uri)
    client = mlflow.MlflowClient()
    # Without an explicit location MLflow writes artifacts to ./mlruns.
    for name in ("credit-underwriting", "gate"):
        if client.get_experiment_by_name(name) is None:
            client.create_experiment(name, (directory / "artifacts" / name).as_uri())
    return uri


@pytest.fixture(scope="session")
def trained(snapshot_dir, tmp_path_factory) -> dict:
    """A real run of the four candidates, registered as challenger and promoted."""
    from ai_platform.ml import tracking, training

    directory = tmp_path_factory.mktemp("mlflow")
    uri = _use_tracking(directory)
    result = training.run(str(snapshot_dir), TRIALS, "credit-underwriting")
    assert tracking.promote()["promoted"]
    return {**result, "tracking_uri": uri}


@pytest.fixture
def tracking_uri(trained) -> str:
    mlflow.set_tracking_uri(trained["tracking_uri"])
    os.environ["MLFLOW_TRACKING_URI"] = trained["tracking_uri"]
    return trained["tracking_uri"]


@pytest.fixture
def fresh_tracking(tmp_path):
    previous = os.environ.get("MLFLOW_TRACKING_URI")
    yield _use_tracking(tmp_path)
    if previous:
        os.environ["MLFLOW_TRACKING_URI"] = previous
        mlflow.set_tracking_uri(previous)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="session")
def predictor(trained):
    """The KServe predictor as its own process, loading the champion from the registry."""
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ai_platform.serving",
            "--model_name=credit-scorer",
            "--model_uri=models:/credit-underwriting@champion",
            f"--http_port={port}",
        ],
        cwd=ROOT,
        env={**os.environ, "MLFLOW_TRACKING_URI": trained["tracking_uri"]},
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(120):
            if process.poll() is not None:
                raise RuntimeError("predictor exited during start-up")
            try:
                if httpx.get(f"{url}/v2/models/credit-scorer/ready").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            time.sleep(0.5)
        else:
            raise RuntimeError("predictor did not become ready")
        yield url
    finally:
        process.terminate()
        process.wait(timeout=30)


@pytest.fixture(scope="session")
def app_db():
    """``APP_DB_*`` environment for a database with the application DDL.

    Uses the server named by APP_DB_HOST if set (CI service container); otherwise starts
    a private one from the local PostgreSQL binaries.
    """
    import psycopg

    stop = None
    before = {k: v for k, v in os.environ.items() if k.startswith("APP_DB_")}
    if "APP_DB_HOST" not in os.environ:
        bindirs = sorted(Path("/usr/lib/postgresql").glob("*/bin"))
        pg_ctl = shutil.which("pg_ctl") or (str(bindirs[-1] / "pg_ctl") if bindirs else None)
        assert pg_ctl, "set APP_DB_HOST or install PostgreSQL"
        base = Path(tempfile.mkdtemp(prefix="credit-pg-"))
        run_as = []
        if getpass.getuser() == "root":
            shutil.chown(base, "postgres")
            run_as = ["runuser", "-u", "postgres", "--"]
        port = free_port()
        data = base / "data"
        options = f"-p {port} -k {base} -c listen_addresses=127.0.0.1 -c fsync=off"
        initdb = [str(Path(pg_ctl).parent / "initdb"), "-U", "postgres", "-A", "trust"]
        # The least helpful encoding, so that clients must not rely on the server default.
        initdb += ["--encoding=SQL_ASCII", "--locale=C", "-D"]
        subprocess.run([*run_as, *initdb, str(data)], check=True, capture_output=True)
        control = [*run_as, pg_ctl, "-D", str(data), "-w"]
        subprocess.run(
            [*control, "-l", str(base / "log"), "-o", options, "start"],
            check=True,
            capture_output=True,
        )
        os.environ.update(
            APP_DB_HOST="127.0.0.1",
            APP_DB_PORT=str(port),
            APP_DB_USER="postgres",
            APP_DB_PASSWORD="",
            APP_DB_NAME="postgres",
        )

        def stop():
            subprocess.run([*control, "-m", "immediate", "stop"], check=False, capture_output=True)
            shutil.rmtree(base, ignore_errors=True)

    from ai_platform.ml.monitoring import app_db_dsn

    with psycopg.connect(app_db_dsn(), autocommit=True) as connection:
        for path in sorted((ROOT / "data_platform/ingestion/sql/app_db").glob("*.sql")):
            connection.execute(path.read_text())
    try:
        yield app_db_dsn()
    finally:
        if stop:
            stop()
            for key in [k for k in os.environ if k.startswith("APP_DB_")]:
                del os.environ[key]
            os.environ.update(before)


def feature_document(applicant: int, row: dict | None) -> dict:
    """What /get-online-features answers for an applicant without pushed values."""
    from ai_platform.features import names

    contract = load_contract()
    never, batch_at = "1970-01-01T00:00:00Z", "2025-01-01T00:00:00Z"
    columns = {contract.key: (applicant, never)}
    for name in contract.features:
        columns[f"{names.BATCH_VIEW}__{name}"] = (row and row[name], batch_at if row else never)
    for name in names.BUREAU_FEATURES:
        columns[f"{names.STREAM_VIEW}__{name}"] = (None, never)
    return {
        "metadata": {"feature_names": list(columns)},
        "results": [
            {"values": [value], "event_timestamps": [stamp], "statuses": ["PRESENT"]}
            for value, stamp in columns.values()
        ],
    }


@pytest.fixture(scope="session")
def feature_server():
    frame = synthetic_frame(50, seed=7).astype(object)
    frame = frame.where(frame.notna(), None)
    contract = load_contract()
    rows = {
        int(record[contract.key]): {name: record[name] for name in contract.features}
        for record in frame.to_dict("records")
    }

    class Handler(BaseHTTPRequestHandler):
        def reply(self, body: dict) -> None:
            payload = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            self.reply({})

        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["content-length"])))
            applicant = body["entities"][contract.key][0]
            self.reply(feature_document(applicant, rows.get(applicant)))

        def log_message(self, *args) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


@pytest.fixture
def synthetic():
    return synthetic_frame
