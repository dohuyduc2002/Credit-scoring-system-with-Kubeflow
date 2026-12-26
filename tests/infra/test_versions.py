"""versions.yaml is the single source of truth for every pin in the repository."""

from __future__ import annotations

import re
import tomllib

import pytest
from platform_repo import INFRA, ROOT, files, versions

VERSIONS = {key: value for group in versions().values() if isinstance(group, dict)
            for key, value in group.items()}  # fmt: skip
PYTHON = versions()["python"]

# Image repository -> the tags versions.yaml allows for it.
IMAGES = {
    "apache/airflow": "{airflow}-python" + PYTHON,
    "clickhouse/clickhouse-server": "{clickhouse}",
    "pgvector/pgvector": "{pgvector}-pg{postgres}",
    "metabase/metabase": "v{metabase}",
    "chrislusf/seaweedfs": "{seaweedfs}",
    "openmetadata/server": "{openmetadata}",
    "docker.elastic.co/beats/filebeat": "{filebeat}",
    "ghcr.io/mlflow/mlflow": "v{mlflow}(-full)?",
    "python": PYTHON + "-slim",
    "confluentinc/cp-schema-registry": "{cp_schema_registry}",
    "confluentinc/cp-kafka-connect": "{cp_kafka_connect}",
    "ghcr.io/kafbat/kafka-ui": "v{kafka_ui}",
    "maximhq/bifrost": "v{bifrost}",
}
# Python distribution -> versions.yaml key.
PACKAGES = {
    "apache-airflow": "airflow", "astronomer-cosmos": "astronomer_cosmos", "dbt-core": "dbt_core",
    "dbt-clickhouse": "dbt_clickhouse", "dbt-metricflow": "dbt_metricflow",
    "openmetadata-ingestion": "openmetadata", "mlflow": "mlflow", "mlflow-tracing": "mlflow", "scikit-learn": "scikit_learn",
    "xgboost": "xgboost", "feast": "feast", "lightgbm": "lightgbm", "optuna": "optuna", "optbinning": "optbinning",
    "pandas": "pandas", "fastapi": "fastapi", "evidently": "evidently", "kfp": "kfp_sdk",
    "kfp-kubernetes": "kfp_sdk", "kserve": "kserve", "opentelemetry-api": "opentelemetry_sdk",
    "opentelemetry-sdk": "opentelemetry_sdk",
    "opentelemetry-exporter-otlp-proto-grpc": "opentelemetry_sdk",
    "langchain": "langchain", "langgraph": "langgraph",
}  # fmt: skip


def pinned_images() -> list[tuple[str, str, str]]:
    """(file, repository, tag) for every image reference in Dockerfiles, manifests and values."""
    found = []
    reference = re.compile(r"^\s*(?:FROM|image:)\s+([\w./-]+):([\w.-]+)", re.MULTILINE)
    split = re.compile(r"repository:\s*([\w./-]+)\s*\n\s*tag:\s*\"?([\w.-]+)")
    for path in [*files("*Dockerfile*"), *files("*.yaml")]:
        if path.suffix == ".dockerignore":
            continue
        text = path.read_text()
        for pattern in (reference, split):
            found += [(str(path.relative_to(ROOT)), *m) for m in pattern.findall(text)]
    return found


@pytest.mark.parametrize("repository", IMAGES)
def test_image_tags_match(repository):
    expected = IMAGES[repository].format(**{k: re.escape(str(v)) for k, v in VERSIONS.items()})
    uses = [(path, tag) for path, name, tag in pinned_images() if name == repository]
    assert uses, f"{repository} is not used anywhere"
    assert [(path, tag) for path, tag in uses if not re.fullmatch(expected, tag)] == []


def test_flink_kafka_connector_jar_matches():
    dockerfile = (INFRA / "docker/flink.Dockerfile").read_text()
    assert f"flink-sql-connector-kafka-{VERSIONS['flink_connector_kafka']}.jar" in dockerfile


def test_no_image_floats():
    assert [use for use in pinned_images() if use[2] in ("latest", "lts", "main")] == []


@pytest.mark.parametrize("path", files("pyproject.toml"), ids=lambda p: str(p.parent.relative_to(ROOT)))
def test_python_pins_match(path):
    project = tomllib.loads(path.read_text()).get("project", {})
    assert PYTHON in project.get("requires-python", PYTHON)
    for requirement in project.get("dependencies", []):
        match = re.fullmatch(r"([\w.-]+)(?:\[[^\]]*\])?==([\w.]+)", requirement)
        if match and match[1] in PACKAGES:
            expected = str(VERSIONS[PACKAGES[match[1]]])
            # openmetadata-ingestion appends a packaging revision (2.1.2.0).
            assert match[2] == expected or match[2].startswith(expected + "."), requirement


def test_helm_values_match():
    airflow = (INFRA / "helm/airflow/values.yaml").read_text()
    assert f'airflowVersion: "{VERSIONS["airflow"]}"' in airflow
    jaeger = (INFRA / "helm/jaeger/values.yaml").read_text()
    assert f"tag: {VERSIONS['jaeger']}" in jaeger


def test_every_version_install_sh_reads_exists():
    script = (INFRA / "install.sh").read_text()
    keys = re.findall(r"\$\(version (\w+)\)", script)
    assert {"airflow_helm_chart", "mlflow_helm_chart", "kagent", "substrate"} <= set(keys)
    assert set(keys) <= set(VERSIONS)


@pytest.mark.parametrize("module", ["gke", "aks", "azure_vm"])
def test_terraform_pins_match(module):
    text = (INFRA / f"terraform/{module}/versions.tf").read_text()
    assert f'required_version = "~> {VERSIONS["terraform"]}"' in text
    provider = "terraform_google" if module == "gke" else "terraform_azurerm"
    assert f'version = "{VERSIONS[provider]}"' in text
    workflow = (ROOT / ".github/workflows/ci.yaml").read_text()
    assert f'terraform_version: "{VERSIONS["terraform"]}"' in workflow


def test_bifrost_is_one_image_everywhere():
    """Deployment, local stack, CI image and test binary: the same tag and digest."""
    kustomization = (INFRA / "kubernetes/llm-gateway/kustomization.yaml").read_text()
    [digest] = re.findall(r"digest: (sha256:[0-9a-f]{64})", kustomization)
    assert f"newTag: v{VERSIONS['bifrost']}\n" in kustomization
    reference = f"maximhq/bifrost:v{VERSIONS['bifrost']}@{digest}"
    for path in ("docker/compose.yaml", "jenkins/Dockerfile.agent", "jenkins/install-tools.sh"):
        assert reference in (INFRA / path).read_text(), path


def test_the_analytics_packages_are_pinned():
    project = tomllib.loads((ROOT / "ai_platform/analytics/pyproject.toml").read_text())["project"]
    for package in ("langchain", "langgraph"):
        assert f"{package}=={VERSIONS[package]}" in project["dependencies"]


def test_ci_tools_match():
    script = (INFRA / "jenkins/install-tools.sh").read_text()
    assert f"version={VERSIONS['clickhouse']}\n" in script


@pytest.mark.parametrize("name", ["packages.yml", "package-lock.yml"])
def test_dbt_package_pins_match(name):
    text = (ROOT / "data_platform/dbt" / name).read_text()
    assert re.findall(r"revision: (\S+)", text) == [VERSIONS["dbt_context_engineering_commit"]]
