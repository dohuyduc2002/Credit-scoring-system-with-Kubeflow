import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs

import mlflow
import pytest
import yaml
from kfp import local

from ai_platform.ml.pipelines import auth, submit
from ai_platform.ml.pipelines.compile import COMPILED, compile_pipeline
from ai_platform.ml.tracking import MODEL_NAME


def test_committed_yaml_is_up_to_date(tmp_path):
    fresh = compile_pipeline(tmp_path / "pipeline.yaml")
    assert COMPILED.read_text() == fresh.read_text(), (
        "run: python -m ai_platform.ml.pipelines.compile"
    )


def test_credentials_come_from_secrets_only():
    pipeline, platform = yaml.safe_load_all(COMPILED.read_text())
    parameters = pipeline["root"]["inputDefinitions"]["parameters"]
    assert set(parameters) == {"snapshot_uri", "mlflow_tracking_uri", "experiment", "trials"}
    executors = platform["platforms"]["kubernetes"]["deploymentSpec"]["executors"]
    assert set(executors) == set(pipeline["deploymentSpec"]["executors"])
    for executor in executors.values():
        assert [s["secretName"] for s in executor["secretAsEnv"]] == [
            "lake-credentials",
            "mlflow-credentials",
        ]
    tasks = pipeline["root"]["dag"]["tasks"]
    training = [t for name, t in tasks.items() if name.startswith("train-candidate")]
    assert len(training) == 4
    assert all(t["dependentTasks"] == ["validate-snapshot"] for t in training)


def test_pipeline_runs_end_to_end_locally(snapshot_dir, fresh_tracking, tmp_path, monkeypatch):
    """The compiled components, executed by KFP's subprocess runner."""
    from ai_platform.ml.pipelines.pipeline import credit_underwriting_training

    monkeypatch.setenv("PATH", f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[2]))
    local.init(runner=local.SubprocessRunner(use_venv=False), pipeline_root=str(tmp_path / "root"))
    credit_underwriting_training(
        snapshot_uri=str(snapshot_dir), mlflow_tracking_uri=fresh_tracking, trials=1
    )
    mlflow.set_tracking_uri(fresh_tracking)
    version = mlflow.MlflowClient().get_model_version_by_alias(MODEL_NAME, "challenger")
    assert float(version.tags["test_roc_auc"]) > 0.6
    assert version.tags["snapshot_id"] == "snap-1"


class FakeKfp:
    def __init__(self):
        self.pipeline_id, self.versions, self.runs = None, [], []

    def get_pipeline_id(self, name, namespace=None):
        return self.pipeline_id

    def upload_pipeline(self, path, pipeline_name, namespace):
        self.pipeline_id = "p1"
        return SimpleNamespace(pipeline_id="p1")

    def list_pipeline_versions(self, pipeline_id, page_token="", page_size=10):
        return SimpleNamespace(pipeline_versions=self.versions, next_page_token=None)

    def upload_pipeline_version(self, path, name, pipeline_id):
        version = SimpleNamespace(display_name=name, pipeline_version_id=f"v{len(self.versions)}")
        self.versions.append(version)
        return version

    def create_experiment(self, name, namespace):
        return SimpleNamespace(experiment_id="e1")

    def run_pipeline(self, **kwargs):
        self.runs.append(kwargs)
        return SimpleNamespace(run_id="r1")

    def create_recurring_run(self, **kwargs):
        self.runs.append(kwargs)
        return SimpleNamespace(recurring_run_id="rr1")

    def wait_for_run_completion(self, run_id, timeout):
        return SimpleNamespace(state="FAILED")


def test_cron_belongs_to_schedule_only():
    for argv in (["schedule", "--snapshot-uri", "s"], ["--snapshot-uri", "s", "--cron", "x"]):
        with pytest.raises(SystemExit):
            submit.parse_args(argv)


def test_submit_reuses_the_version_of_an_unchanged_pipeline():
    client = FakeKfp()
    run = submit.parse_args(["--snapshot-uri", "s3://b/s", "--trials", "3"])
    schedule = submit.parse_args(
        ["schedule", "--snapshot-uri", "s3://b/s", "--cron", "0 0 3 * * 1"]
    )
    assert submit.submit(client, run) == {"run_id": "r1"}
    assert submit.submit(client, schedule) == {"recurring_run_id": "rr1"}
    assert len(client.versions) == 1
    assert client.runs[0]["params"]["trials"] == 3
    assert client.runs[1]["cron_expression"] == "0 0 3 * * 1"
    run.wait = 1
    with pytest.raises(SystemExit, match="FAILED"):
        submit.submit(client, run)


class FakeDex(BaseHTTPRequestHandler):
    """oauth2-proxy + Dex: redirect to login, form post, session cookie."""

    def _reply(self, status, **headers):
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.end_headers()

    def do_GET(self):
        if self.path == "/":
            if "session=ok" in self.headers.get("Cookie", ""):
                return self._reply(200)
            return self._reply(302, Location="/dex/auth")
        return self._reply(200)

    def do_POST(self):
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        if self.path == "/dex/auth/local" and form["password"] == ["right"]:
            return self._reply(303, Location="/", Set_Cookie="session=ok; Path=/")
        return self._reply(200)

    def log_message(self, *args):
        pass


def test_dex_login(monkeypatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeDex)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host = f"http://127.0.0.1:{server.server_port}/"
    try:
        assert auth.dex_session_cookies(host, "user@example.com", "right") == "session=ok"
        with pytest.raises(RuntimeError, match="login failed"):
            auth.dex_session_cookies(host, "user@example.com", "wrong")
    finally:
        server.shutdown()
