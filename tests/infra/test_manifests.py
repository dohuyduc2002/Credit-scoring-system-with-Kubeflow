"""Every kustomization builds, validates strictly, is hardened and routes to real Services."""

from __future__ import annotations

import json
import re
import subprocess
from xml.etree import ElementTree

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
        for name in ("agents", "data-platform", "gateway", "kubeflow-config", "llm-gateway", "ml-serving",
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
    if spec.get("enableServiceLinks") is not False:
        # A Service named clickhouse would otherwise set CLICKHOUSE_PORT to a tcp:// URL.
        problems.append("reads Service variables")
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
    assert {"app-postgres", "clickhouse", "metabase", "credit-mcp"} <= names
    problems = {w["metadata"]["name"]: pod_problems(w) for w in workloads}
    assert {name: found for name, found in problems.items() if found} == {}


def scorer() -> dict:
    [found] = [
        o["spec"]
        for o in objects(INFRA / "kubernetes/ml-serving")
        if o["kind"] == "InferenceService" and o["metadata"]["name"] == "credit-scorer"
    ]
    return found


@pytest.mark.parametrize("component", ["transformer", "predictor"])
def test_the_scorer_is_hardened_like_any_workload(component):
    assert pod_problems({"spec": {"template": {"spec": scorer()[component]}}}) == []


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
    assert {"mlflow", "metabase", "airflow-api-server", "openmetadata", "knative-local-gateway",
            "grafana", "jaeger", "seaweedfs-all-in-one", "istio-ingressgateway",
            "credit-review-api"} <= exposed  # fmt: skip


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


def network_policy(component: str, name: str) -> dict:
    documents = objects(INFRA / "kubernetes" / component)
    [policy] = [o for o in documents if o["kind"] == "NetworkPolicy" and o["metadata"]["name"] == name]
    return policy["spec"]


def peers(rules: list[dict], side: str) -> set[tuple[str | None, str | None]]:
    """(namespace, app name) of every pod peer; a missing app name admits the whole namespace."""
    return {
        (
            peer.get("namespaceSelector", {}).get("matchLabels", {}).get("kubernetes.io/metadata.name"),
            peer.get("podSelector", {}).get("matchLabels", {}).get("app.kubernetes.io/name"),
        )
        for rule in rules
        for peer in rule[side]
        if "ipBlock" not in peer
    }


def test_only_the_agent_gateway_reaches_the_llm_gateway():
    spec = network_policy("llm-gateway", "bifrost")
    assert spec["policyTypes"] == ["Ingress", "Egress"]
    assert peers(spec["ingress"], "from") == {("agent-gateway", "agent-gateway"), ("monitoring", None)}
    [public] = [rule for rule in spec["egress"] if "ipBlock" in rule["to"][0]]
    assert public["ports"] == [{"protocol": "TCP", "port": 443}]
    assert {"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"} <= set(
        public["to"][0]["ipBlock"]["except"]
    )
    # Its admin API and UI have no public route.
    for route in (o for o in platform_objects() if o["kind"] == "HTTPRoute"):
        assert route["metadata"].get("namespace") != "llm-gateway", route["metadata"]["name"]


def test_the_self_hosted_model_is_reached_through_the_llm_gateway_only():
    documents = objects(INFRA / "kubernetes/ml-serving")
    admitted = {
        namespace
        for o in documents
        if o["kind"] == "NetworkPolicy"
        for namespace, _ in peers(o["spec"].get("ingress", []), "from")
    }
    assert "llm-gateway" in admitted and "agent-gateway" not in admitted
    egress = peers(network_policy("agent-gateway", "agent-gateway")["egress"], "to")
    assert ("llm-gateway", "bifrost") in egress and ("data-platform", "semantic-mcp") in egress
    assert not {"istio-system", "credit-serving", "knative-serving"} & {namespace for namespace, _ in egress}


def test_the_semantic_layer_and_the_analytics_agent_have_one_way_in():
    semantic = network_policy("data-platform", "semantic-mcp")
    assert peers(semantic["ingress"], "from") == {("agent-gateway", "agent-gateway"), ("monitoring", None)}
    analytics = network_policy("agents", "analytics-api")
    assert {namespace for namespace, _ in peers(analytics["ingress"], "from")} == {
        "platform-ingress",
        "monitoring",
    }
    # No direct way to the model, the LLM gateway or the warehouse.
    assert {namespace for namespace, _ in peers(analytics["egress"], "to")} == {
        "kube-system",
        "data-platform",
        "agent-gateway",
        "mlflow",
    }

    def ports(target: str) -> set[int]:
        return {
            p["port"]
            for rule in analytics["egress"]
            if any(namespace == target for namespace, _ in peers([rule], "to"))
            for p in rule["ports"]
        }

    assert ports("data-platform") == {3000, 5432}
    assert ports("mlflow") == {5000}  # its traces


def test_semantic_mcp_and_metabase_never_sign_in_as_the_warehouse_owner():
    documents = {(o["kind"], o["metadata"]["name"]): o for o in objects(INFRA / "kubernetes/data-platform")}

    def container(kind: str, name: str) -> dict:
        [found] = documents[(kind, name)]["spec"]["template"]["spec"]["containers"]
        return found

    semantic = container("Deployment", "semantic-mcp")
    assert {name for name, _ in secret_references(semantic)} == {
        "clickhouse-reader-credentials",
        "semantic-mcp-auth",
    }
    env = {e["name"]: e.get("valueFrom", {}).get("secretKeyRef") for e in semantic["env"]}
    for part in ("USER", "PASSWORD"):
        assert env[f"CLICKHOUSE_{part}"] == {
            "name": "clickhouse-reader-credentials",
            "key": f"CLICKHOUSE_READER_{part}",
        }
    # The provisioner builds with the owner and hands Metabase the reader (provision.py reads these).
    job = secret_references(container("Job", "metabase-dashboard"))
    assert "clickhouse-reader-credentials" in {name for name, _ in job}
    metabase = {name for name, _ in secret_references(container("Deployment", "metabase"))}
    assert "clickhouse-credentials" not in metabase

    services = yaml.safe_load((INFRA / "docker/compose.yaml").read_text())["services"]
    assert services["semantic-mcp"]["environment"]["CLICKHOUSE_USER"] == "credit_reader"
    assert "READER" in services["semantic-mcp"]["environment"]["CLICKHOUSE_PASSWORD"]
    assert services["metabase-provision"]["environment"]["CLICKHOUSE_READER_USER"] == "credit_reader"
    assert not any(key.startswith("CLICKHOUSE") for key in services["metabase"].get("environment", {}))


def test_the_read_only_account_cannot_write_and_sees_only_what_it_shows():
    users = ElementTree.parse(INFRA / "kubernetes/data-platform/clickhouse/reader.xml").getroot()
    assert users.findtext("profiles/reader/readonly") == "2"
    assert users.findtext("users/credit_reader/profile") == "reader"
    assert [query.text for query in users.iter("query")] == [
        "GRANT SELECT ON gold.*",
        "GRANT SELECT ON context.*",
        "GRANT SELECT ON system.parts",
        "GRANT SELECT ON stream.bureau_merged",
    ]


def test_the_self_hosted_model_has_cache_for_one_full_request():
    """vLLM refuses to start otherwise, and ignores a misspelled variable."""
    manifest = (INFRA / "kubernetes/ml-serving/base/credit-llm.yaml").read_text()
    model = yaml.safe_load(manifest)["spec"]["predictor"]["model"]
    args = dict(arg.removeprefix("--").split("=", 1) for arg in model["args"] if "=" in arg)
    cache_gib = int({e["name"]: e["value"] for e in model["env"]}["VLLM_CPU_KVCACHE_SPACE"])
    # Qwen3-0.6B: key and value, 28 layers, 8 key-value heads of 128, 4 bytes in float32.
    token = 2 * 28 * 8 * 128 * 4
    assert model["storageUri"].endswith("Qwen3-0.6B") and args["dtype"] == "float32"
    assert int(args["max-model-len"]) * token <= cache_gib * 2**30
    # The cache, the weights (about 2.8 GiB) and the server itself.
    assert int(model["resources"]["requests"]["memory"].removesuffix("Gi")) >= cache_gib + 5


def test_clients_may_reach_the_port_model_traffic_arrives_on():
    upstream = INFRA / "kubeflow/manifests/common/knative/knative-serving/base/upstream/net-istio.yaml"
    service = next(o for o in yaml.safe_load_all(upstream.read_text())
                   if o and (o["kind"], o["metadata"]["name"]) == ("Service", "knative-local-gateway"))  # fmt: skip
    http = next(port for port in service["spec"]["ports"] if port["port"] == 80)
    policy = network_policy("ml-serving/base", "allow-credit-clients-to-local-gateway")
    allowed = [port["port"] for rule in policy["ingress"] for port in rule["ports"]]
    assert allowed == [http["targetPort"]]


def test_mlflow_can_write_its_metrics_and_runs_no_job_workers():
    values = yaml.safe_load((INFRA / "helm/mlflow/values.yaml").read_text())
    assert [mount["mountPath"] for mount in values["extraVolumeMounts"]] == ["/mlflow"]
    assert values["extraEnvVars"]["MLFLOW_SERVER_ENABLE_JOB_EXECUTION"] == "false"


def reaches(rules: list[dict], side: str) -> set[tuple[str, str | None, int]]:
    """(namespace, app label, port) of every rule that names its peers and ports."""
    found = set()
    for rule in rules:
        for peer in rule.get(side, []):
            namespace = peer["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
            labels = peer.get("podSelector", {}).get("matchLabels", {})
            app = labels.get("app.kubernetes.io/name") or labels.get("app")
            found |= {(namespace, app, port["port"]) for port in rule.get("ports", [])}
    return found


def admits(policy: dict, namespace: str, labels: dict[str, str]) -> bool:
    for rule in policy["ingress"]:
        for peer in rule["from"]:
            selected = peer.get("namespaceSelector", {}).get("matchLabels", {})
            wanted = peer.get("podSelector", {}).get("matchLabels", {})
            if selected.get("kubernetes.io/metadata.name") == namespace and wanted.items() <= labels.items():
                return True
    return False


# The labels KServe gives the transformer's pods.
TRANSFORMER = {"serving.kserve.io/inferenceservice": "credit-scorer", "component": "transformer"}
MCP = {"app.kubernetes.io/name": "credit-mcp"}


def test_the_transformer_reaches_the_feature_store_its_log_and_the_model_only():
    policy = network_policy("ml-serving/base", "credit-scorer-transformer")
    assert policy["podSelector"]["matchLabels"] == TRANSFORMER
    assert reaches(policy["egress"], "to") == {
        ("kube-system", None, 53),
        ("data-platform", "feast-server", 6566),
        ("data-platform", "app-postgres", 5432),
        ("istio-system", "cluster-local-gateway", 8081),
        ("monitoring", None, 4317),
    }
    predictor = network_policy("ml-serving/base", "credit-scorer")
    assert predictor["podSelector"]["matchLabels"]["component"] == "predictor"
    assert not [n for n, _, _ in reaches(predictor["egress"], "to") if n in ("data-platform", "istio-system")]


@pytest.mark.parametrize(("namespace", "labels"), [("credit-serving", TRANSFORMER), ("credit-agents", MCP)])
def test_both_readers_of_the_online_store_are_admitted_to_it(namespace, labels):
    assert admits(network_policy("feast", "feast-server"), namespace, labels)


def test_scoring_clients_reach_the_local_gateway():
    policy = network_policy("ml-serving/base", "allow-credit-clients-to-local-gateway")
    for namespace, labels in (
        ("credit-serving", TRANSFORMER),
        ("credit-agents", MCP),
        ("data-platform", {}),
        ("platform-ingress", {}),
    ):
        assert admits(policy, namespace, labels), namespace
    assert not admits(policy, "credit-agents", {"app.kubernetes.io/name": "insights-mcp"})


def test_the_external_route_exposes_only_predictions():
    [route] = [
        o for o in platform_objects()
        if o["kind"] == "HTTPRoute" and o["metadata"]["name"] == "credit-scorer"
    ]  # fmt: skip
    [rule] = route["spec"]["rules"]
    assert [match["path"] for match in rule["matches"]] == [
        {"type": "Exact", "value": "/v1/models/credit-scorer:predict"}
    ]
    [rewrite] = rule["filters"]
    assert rewrite["urlRewrite"]["hostname"] == "credit-scorer.credit-serving.svc.cluster.local"
    denied = next(
        o for o in platform_objects()
        if o["kind"] == "AuthorizationPolicy" and o["metadata"]["name"] == "platform-gateway-private-hosts"
    )  # fmt: skip
    hosts = denied["spec"]["rules"][0]["to"][0]["operation"]["hosts"]
    assert set(route["spec"]["hostnames"]) <= set(hosts)
