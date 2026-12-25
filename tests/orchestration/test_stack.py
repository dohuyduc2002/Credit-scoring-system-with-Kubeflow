"""The local compose stack and its images, checked without a Docker daemon."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
import yaml
from conftest import ROOT

DOCKER = ROOT / "infra/docker"
EXAMPLE = (DOCKER / ".env.example").read_text()
ONE_SHOT = {
    "airflow-init",
    "create-buckets",
    "seed",
    "metabase-provision",
    "openmetadata-migrate",
    "kafka-topics",
    "source-init",
    "connectors",
    "flink-job",
    "feast-apply",
    "analytics-init",
}
SECRET = re.compile(
    r"(?!.*_FILE$).*(?:PASSWORD|REDISCLI_AUTH|SECRET|FERNET|JWT_TOKEN|ACCESS_KEY|ENCRYPTION|DB_PASS$)"
)


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> dict:
    if not shutil.which("docker"):
        pytest.fail("the docker CLI (no daemon needed) is required to render the compose file")
    env_file = tmp_path_factory.mktemp("env") / "dummy.env"
    env_file.write_text(re.sub(r"=$", "=Dummy0value", EXAMPLE, flags=re.MULTILINE))
    rendered = subprocess.run(
        ["docker", "compose", "--env-file", str(env_file), "-f", str(DOCKER / "compose.yaml")]
        + ["--profile", "openmetadata", "--profile", "streaming", "--profile", "analytics"]
        + ["config", "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(rendered.stdout)["services"]


def test_long_running_services_have_healthchecks(stack):
    assert ONE_SHOT < set(stack)
    for name, service in stack.items():
        if name not in ONE_SHOT:
            assert service.get("healthcheck"), name


def test_healthchecks_only_use_programs_their_image_has(stack):
    """Found by running the stack: these images dropped the shell and curl."""
    assert stack["clickhouse"]["healthcheck"]["test"][:2] == ["CMD", "clickhouse-client"]
    assert "curl" not in str(stack["schema-registry"]["healthcheck"]["test"])


def test_the_flink_job_is_submitted_with_the_cluster_configuration(stack):
    """Skipping the image's entrypoint loses FLINK_PROPERTIES: no checkpoint runs, and the
    exactly-once sinks never commit."""
    assert not stack["flink-job"].get("entrypoint")
    properties = stack["flink-job"]["environment"]["FLINK_PROPERTIES"]
    assert "execution.checkpointing.interval" in properties


def test_mlflow_names_the_driver_its_image_installs(stack):
    [uri] = [a for a in stack["mlflow"]["command"] if a.startswith("--backend-store-uri=")]
    assert uri.startswith("--backend-store-uri=postgresql+psycopg2://")
    assert "psycopg2-binary" in (DOCKER / "mlflow.Dockerfile").read_text()


def test_ports_are_only_published_on_loopback(stack):
    for name, service in stack.items():
        for port in service.get("ports", []):
            assert port["host_ip"] == "127.0.0.1", name


def test_no_secret_is_written_into_the_repository(stack):
    for line in EXAMPLE.splitlines():
        key, _, value = line.partition("=")
        if SECRET.match(key):
            assert value == "", key
    raw = yaml.safe_load((DOCKER / "compose.yaml").read_text())["services"]
    for name, service in raw.items():
        for key, value in (service.get("environment") or {}).items():
            if SECRET.match(key):
                assert str(value).startswith("${"), f"{name}.{key}"


def test_images_follow_versions_yaml(stack):
    versions = yaml.safe_load((ROOT / "versions.yaml").read_text())
    data = versions["data_platform"]
    images = {service["image"] for service in stack.values()}
    assert f"metabase/metabase:v{data['metabase']}" in images
    assert f"openmetadata/server:{data['openmetadata']}" in images
    assert f"pgvector/pgvector:{data['pgvector']}-pg{data['postgres']}" in images
    assert f"clickhouse/clickhouse-server:{data['clickhouse']}" in images
    assert f"chrislusf/seaweedfs:{versions['platform']['seaweedfs']}" in images
    airflow = (DOCKER / "airflow.Dockerfile").read_text()
    assert f"apache/airflow:{data['airflow']}-python{versions['python']}" in airflow
    assert f"astronomer-cosmos=={data['astronomer_cosmos']}" in airflow
    assert f"mlflow:v{versions['ml']['mlflow']}" in (DOCKER / "mlflow.Dockerfile").read_text()
    assert any(i.startswith(f"maximhq/bifrost:v{versions['agents']['bifrost']}@sha256:") for i in images)


def test_the_local_llm_gateway_runs_the_cluster_configuration(stack):
    mounted = {v["target"]: v["source"] for v in stack["bifrost"]["volumes"]}
    assert mounted["/app/data/config.json"] == str(ROOT / "infra/kubernetes/llm-gateway/config.json")
    assert stack["bifrost"]["working_dir"] == "/app/data"
    # One local user: semantic-mcp takes the analytics key as its token.
    api, semantic = stack["analytics-api"]["environment"], stack["semantic-mcp"]["environment"]
    assert api["GATEWAY_API_KEY"] == semantic["MCP_AUTH_TOKEN"]
    assert api["LLM_BASE_URL"] == "http://bifrost:8080/v1"


@pytest.mark.parametrize("dockerfile", sorted(DOCKER.glob("*Dockerfile")), ids=lambda p: p.name)
def test_final_image_does_not_run_as_root(dockerfile):
    final = dockerfile.read_text().split("\nFROM ")[-1]
    users = re.findall(r"^USER (\S+)", final, flags=re.MULTILINE)
    assert users and users[-1] not in {"root", "0"}


def test_every_component_venv_in_the_airflow_image_has_a_lock_file():
    airflow = (DOCKER / "airflow.Dockerfile").read_text()
    locks = re.findall(r"COPY \S+/pyproject.toml (\S+)/uv.lock /tmp/(\w+)/", airflow)
    assert {name for _, name in locks} == {"data", "ml", "agents", "om", "features"}
    for source, _ in locks:
        assert (ROOT / source / "uv.lock").is_file(), source


def test_connectors_are_registered_from_the_cluster_manifest(monkeypatch):
    """The same KafkaConnector resources drive the local Connect worker."""
    monkeypatch.syspath_prepend(str(DOCKER / "streaming"))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    from register_connectors import register

    received = {}

    class Connect(BaseHTTPRequestHandler):
        def do_PUT(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received[self.path] = json.loads(body)
            self.send_response(201)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Connect)
    Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}"
        names = register(ROOT / "infra/kubernetes/streaming/connectors.yaml", url)
    finally:
        server.shutdown()

    assert names == ["loan-system-source", "bureau-merged-clickhouse"]
    sink = received["/connectors/bureau-merged-clickhouse/config"]
    assert sink["connector.class"] == "com.clickhouse.kafka.connect.ClickHouseSinkConnector"
    assert (sink["ssl"], sink["port"], sink["tasks.max"]) == ("false", "8123", "1")
    assert all(isinstance(v, str) for config in received.values() for v in config.values())
