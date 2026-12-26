"""Synthetic snapshot, one real (small) training run, a throwaway PostgreSQL, a stub feature server
(tests/features runs the real one), an OTLP collector and the two KServe processes of the scorer."""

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
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc
import httpx
import mlflow
import numpy as np
import pandas as pd
import pytest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
from opentelemetry.proto.collector.trace.v1.trace_service_pb2_grpc import (
    TraceServiceServicer,
    add_TraceServiceServicer_to_server,
)

from ai_platform.features import names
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


class Collector(TraceServiceServicer):
    """OTLP/gRPC receiver that keeps (service name, span)."""

    def __init__(self) -> None:
        self.spans: list[tuple[str, object]] = []
        self.server = grpc.server(ThreadPoolExecutor(max_workers=2))
        add_TraceServiceServicer_to_server(self, self.server)
        self.url = f"http://127.0.0.1:{self.server.add_insecure_port('127.0.0.1:0')}"
        self.server.start()

    def Export(self, request, context):
        for resource in request.resource_spans:
            values = {a.key: a.value.string_value for a in resource.resource.attributes}
            for scope in resource.scope_spans:
                self.spans += [(values.get("service.name"), span) for span in scope.spans]
        return ExportTraceServiceResponse()


@pytest.fixture(scope="session")
def collector():
    found = Collector()
    yield found
    found.server.stop(None)


def serve_process(module: list[str], ready: str, env: dict[str, str]):
    """`python -m module` from the repository root on a free port, until `ready` answers 200."""
    port = free_port()
    process = subprocess.Popen(
        [sys.executable, "-m", *module, f"--http_port={port}"],
        cwd=ROOT,
        env={**os.environ, **env},
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(120):
            if process.poll() is not None:
                raise RuntimeError(f"{module[0]} exited during start-up")
            try:
                if httpx.get(f"{url}{ready}").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            time.sleep(0.5)
        else:
            raise RuntimeError(f"{module[0]} did not become ready")
        yield url
    finally:
        process.terminate()
        process.wait(timeout=30)


def tracing_env(collector: Collector) -> dict[str, str]:
    return {"OTEL_EXPORTER_OTLP_ENDPOINT": collector.url, "OTEL_BSP_SCHEDULE_DELAY": "100"}


@pytest.fixture(scope="session")
def predictor(trained, collector):
    """The KServe predictor as its own process, loading the champion from the registry."""
    yield from serve_process(
        [
            "ai_platform.serving",
            "--model_name=credit-scorer",
            "--model_uri=models:/credit-underwriting@champion",
        ],
        "/v2/models/credit-scorer/ready",
        {"MLFLOW_TRACKING_URI": trained["tracking_uri"], **tracing_env(collector)},
    )


@pytest.fixture(scope="session")
def transformer(predictor, feature_server, app_db, collector):
    """The KServe transformer as its own process, in front of the predictor."""
    yield from serve_process(
        [
            "ai_platform.serving.transformer",
            "--model_name=credit-scorer",
            f"--predictor_host={predictor.removeprefix('http://')}",
        ],
        "/v1/models/credit-scorer",
        {"FEAST_SERVER_URL": feature_server.url, **tracing_env(collector)},
    )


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


def feature_document(applicant: int, row: dict | None, views=tuple(names.VIEWS)) -> dict:
    """What /get-online-features answers. `views` are those holding a row of the applicant."""
    never, pushed_at = "1970-01-01T00:00:00Z", "2025-01-01T00:00:00.000001Z"
    columns = {"sk_id_curr": (applicant, never)}
    for view, features in names.VIEWS.items():
        present = row is not None and view in views
        for name in features:
            columns[f"{view}__{name}"] = (
                row[name] if present else None,
                pushed_at if present else never,
            )
    return {
        "metadata": {"feature_names": list(columns)},
        "results": [
            {"values": [value], "event_timestamps": [stamp], "statuses": ["PRESENT"]}
            for value, stamp in columns.values()
        ],
    }


class FeatureServer:
    """Answers /get-online-features from `rows`; `expected` is the model input of an applicant."""

    # An application without bureau record or earlier loans.
    new_applicant = 200_000
    # Answered with an error status.
    broken_applicant = 500_000

    def __init__(self) -> None:
        frame = synthetic_frame(50, seed=7).astype(object)
        frame = frame.where(frame.notna(), None)
        contract = load_contract()
        self.rows = {
            int(record[contract.key]): {name: record[name] for name in contract.features}
            for record in frame.to_dict("records")
        }
        self.rows[self.new_applicant] = self.rows[100_000]
        self.requests: list[tuple[str, dict, dict]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                fake.requests.append((self.path, body, dict(self.headers)))
                applicant = body["entities"]["sk_id_curr"][0]
                status = 500 if applicant == fake.broken_applicant else 200
                payload = json.dumps(fake.document(applicant)).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def document(self, applicant: int) -> dict:
        views = (names.APPLICATION_VIEW,) if applicant == self.new_applicant else tuple(names.VIEWS)
        return feature_document(applicant, self.rows.get(applicant), views)

    def expected(self, applicant: int) -> dict:
        """The gold row: without bureau record or earlier loans, counts and sums are zero."""
        row = dict(self.rows[applicant])
        if applicant == self.new_applicant:
            for column in load_contract().columns:
                if column.name in names.BUREAU_FEATURES + names.HISTORY_FEATURES:
                    row[column.name] = None if column.nullable else 0.0
        return row


@pytest.fixture(scope="session")
def feature_server():
    fake = FeatureServer()
    yield fake
    fake.server.shutdown()


@pytest.fixture
def synthetic():
    return synthetic_frame
