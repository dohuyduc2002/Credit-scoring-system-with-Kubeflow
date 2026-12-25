"""Every kustomization builds, validates strictly, is hardened and routes to real Services."""

from __future__ import annotations

import json
import re
import subprocess

import pytest
import yaml
from platform_repo import (
    CRD_SCHEMAS,
    INFRA,
    objects,
    overlays,
    platform_objects,
    tool,
    versions,
    write_crd_schemas,
)
from test_install import install

KUBERNETES = "1.35.0"
WORKLOADS = ("Deployment", "StatefulSet")
# Services created by Helm releases: name -> (namespace, port, values file). The names follow
# fullnameOverride (checked below); ports are chart defaults unless the values set them.
CHART_SERVICES = {
    "airflow-api-server": ("data-platform", 8080, "airflow", "airflow"),
    "mlflow": ("mlflow", 5000, "mlflow", "mlflow"),
    "openmetadata": ("openmetadata", 8585, "openmetadata", None),
    "grafana": ("monitoring", 80, "kube-prometheus-stack", "grafana"),
    "jaeger": ("monitoring", 16686, "jaeger", "jaeger"),
    "seaweedfs-all-in-one": ("data-platform", 8333, "seaweedfs", "seaweedfs"),
}


@pytest.fixture(scope="module")
def schemas(tmp_path_factory):
    """Schemas for the CRDs the Kubeflow overlay installs (Istio, KServe, cert-manager, ...)."""
    directory = tmp_path_factory.mktemp("crds")
    write_crd_schemas(objects(INFRA / "kubeflow"), directory)
    return directory


def test_the_platform_overlays_are_found():
    found = {path.relative_to(INFRA).as_posix() for path in overlays()}
    expected = {"kubeflow"} | {
        f"kubernetes/{name}"
        for name in ("agents", "data-platform", "gateway", "kubeflow-config", "ml-serving",
                     "ml-serving/overlays/canary", "namespaces", "observability")
    }  # fmt: skip
    assert expected <= found


@pytest.mark.parametrize("directory", overlays(), ids=lambda path: path.relative_to(INFRA).as_posix())
def test_overlay_builds_and_validates(directory, schemas):
    # CRDs are skipped; their long descriptions also trip kubeconform's YAML splitter.
    documents = "\n".join(
        "---\n" + json.dumps(o, default=str)
        for o in objects(directory) if o["kind"] != "CustomResourceDefinition"
    )  # fmt: skip
    done = subprocess.run(
        [tool("kubeconform"), "-strict", "-summary", "-kubernetes-version", KUBERNETES,
         "-schema-location", "default",
         "-schema-location", f"{CRD_SCHEMAS}/{{{{.ResourceKind}}}}_{{{{.ResourceAPIVersion}}}}.json",
         "-schema-location", f"{schemas}/{{{{.ResourceKind}}}}_{{{{.ResourceAPIVersion}}}}.json"],
        input=documents, capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout + done.stderr
    assert "Invalid: 0, Errors: 0" in done.stdout


def pod_problems(workload: dict) -> list[str]:
    spec = workload["spec"]["template"]["spec"]
    pod = spec.get("securityContext", {})
    problems = []
    for container in spec["containers"] + spec.get("initContainers", []):
        context = {**pod, **container.get("securityContext", {})}
        resources = container.get("resources", {})
        for section in ("requests", "limits"):
            if not {"cpu", "memory"} <= set(resources.get(section, {})):
                problems.append(f"{container['name']}: {section}")
        if not context.get("runAsNonRoot") or context.get("runAsUser") == 0:
            problems.append(f"{container['name']}: runs as root")
        if context.get("allowPrivilegeEscalation") is not False:
            problems.append(f"{container['name']}: privilege escalation")
    for container in spec["containers"]:
        for probe in ("readinessProbe", "livenessProbe"):
            if probe not in container:
                problems.append(f"{container['name']}: no {probe}")
    return problems


def test_every_workload_has_probes_resources_and_runs_as_non_root():
    workloads = [o for o in platform_objects() if o["kind"] in WORKLOADS]
    names = {w["metadata"]["name"] for w in workloads}
    assert {"app-postgres", "clickhouse", "metabase", "credit-api", "credit-mcp"} <= names
    problems = {w["metadata"]["name"]: pod_problems(w) for w in workloads}
    assert {name: found for name, found in problems.items() if found} == {}


def test_the_only_root_daemonset_drops_everything_but_file_access():
    daemonsets = [o for o in platform_objects() if o["kind"] == "DaemonSet"]
    assert [d["metadata"]["name"] for d in daemonsets] == ["filebeat"]
    container = daemonsets[0]["spec"]["template"]["spec"]["containers"][0]
    assert container["securityContext"]["capabilities"] == {
        "drop": ["ALL"],
        "add": ["DAC_READ_SEARCH"],
    }
    assert {"requests", "limits"} <= set(container["resources"])
    assert "livenessProbe" in container and "readinessProbe" in container


def services() -> dict[tuple[str, str], set[int]]:
    found = {
        (s["metadata"].get("namespace"), s["metadata"]["name"]): {p["port"] for p in s["spec"]["ports"]}
        for s in [*platform_objects(), *objects(INFRA / "kubeflow")]
        if s["kind"] == "Service"
    }
    for name, (namespace, port, _, _) in CHART_SERVICES.items():
        found[(namespace, name)] = {port}
    return found


@pytest.mark.parametrize("name", CHART_SERVICES)
def test_chart_service_names_follow_the_values(name):
    _, port, chart, fullname = CHART_SERVICES[name]
    text = (INFRA / f"helm/{chart}/values.yaml").read_text()
    values = yaml.safe_load(text)
    if chart == "kube-prometheus-stack":
        values = values["grafana"]
    assert values.get("fullnameOverride") == fullname
    if chart == "mlflow":
        assert values["service"]["port"] == port


def test_every_route_backend_exists_and_hosts_are_unique():
    routes = [o for o in platform_objects() if o["kind"] == "HTTPRoute"]
    known = services()
    hosts, exposed = [], set()
    for route in routes:
        for rule in route["spec"]["rules"]:
            for backend in rule.get("backendRefs", []):
                namespace = backend.get("namespace", route["metadata"].get("namespace"))
                assert backend["port"] in known.get((namespace, backend["name"]), set()), (
                    f"{route['metadata']['name']} -> {namespace}/{backend['name']}:{backend['port']}"
                )
                exposed.add(backend["name"])
                hosts.extend(route["spec"]["hostnames"])
    assert len(hosts) == len(set(hosts))
    assert {"mlflow", "metabase", "airflow-api-server", "openmetadata", "credit-api", "grafana",
            "jaeger", "seaweedfs-all-in-one", "istio-ingressgateway", "credit-review-api"} <= exposed  # fmt: skip


def secret_references(node: object):
    """(Secret name, key or None) for every envFrom and secretKeyRef under ``node``."""
    if isinstance(node, list):
        for item in node:
            yield from secret_references(item)
    if not isinstance(node, dict):
        return
    for key, value in node.items():
        if key == "secretRef" and isinstance(value, dict) and "name" in value:
            yield value["name"], None
        elif key == "secretKeyRef" and not value.get("optional"):
            yield value["name"], value["key"]
        else:
            yield from secret_references(value)


def test_namespaced_references_resolve_inside_the_platform(tmp_path):
    """Secrets and keys referenced by our objects are created by install.sh in that namespace."""
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    missing, seen = [], 0
    for resource in platform_objects():
        namespace = resource["metadata"].get("namespace")
        for name, key in secret_references(resource.get("spec", {})):
            seen += 1
            data = secrets.get(f"{namespace}/{name}")
            if data is None or (key and key not in data):
                missing.append(f"{resource['kind']} {namespace}/{name} {key or ''}".strip())
    assert seen > 20
    assert not sorted(set(missing))


def test_clickhouse_is_locked_down():
    directory = INFRA / "kubernetes/data-platform"
    found = {(o["kind"], o["metadata"]["name"].split("-config-")[0]): o for o in objects(directory)}
    policy = found[("NetworkPolicy", "clickhouse")]["spec"]["ingress"]

    def namespaces(port: int) -> set[str]:
        return {
            source["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
            for rule in policy
            if port in {p["port"] for p in rule["ports"]}
            for source in rule["from"]
        }

    assert namespaces(8123) == namespaces(9000) == {"data-platform", "openmetadata"}
    assert namespaces(9363) == {"monitoring"}
    config = next(o for o in objects(directory) if o["metadata"]["name"].startswith("clickhouse-config"))
    assert '<default remove="remove"/>' in config["data"]["users.xml"]
    server = config["data"]["server.xml"]
    limit = found[("StatefulSet", "clickhouse")]["spec"]["template"]["spec"]["containers"][0]
    gibibytes = int(limit["resources"]["limits"]["memory"].removesuffix("Gi"))
    used = int(re.search(r"<max_server_memory_usage>(\d+)<", server)[1])
    assert 0.7 * gibibytes * 2**30 < used < 0.9 * gibibytes * 2**30
    assert limit["image"].endswith(versions()["data_platform"]["clickhouse"])
