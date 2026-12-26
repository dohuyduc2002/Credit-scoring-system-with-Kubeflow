"""The architecture diagrams name only things that exist in the repository, and the images are up to date.

Needs pytest and PyYAML only: it reads the diagram sources, the manifests and the committed SVG files.
"""

import ast
import math
import re
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from itertools import pairwise
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SOURCES = ROOT / "scripts/diagrams"
IMAGES = ROOT / "docs/architecture/diagrams"
OVERVIEWS = ("platform_architecture", "data_ml_architecture", "agent_architecture", "streaming_architecture")
DETAILS = {
    "k8s_agents": ("agents",),
    "k8s_agent_gateway": ("agent-gateway", "llm-gateway"),
    "k8s_streaming": ("streaming",),
    "k8s_feast": ("feast",),
    "k8s_ml_serving": ("ml-serving",),
    "k8s_gateway": ("gateway",),
    "k8s_data_observability": ("data-platform", "observability"),
}
WORKLOADS = (
    "Deployment",
    "StatefulSet",
    "DaemonSet",
    "InferenceService",
    "FlinkDeployment",
    "KafkaConnector",
)
EXTERNAL = {"client", "analyst", "data_analyst", "external_llm", "ci.github"}


def manifests(*components: str) -> list[dict]:
    """Objects of the given infra/kubernetes directories (all of them by default), kustomize patches aside."""
    base = ROOT / "infra/kubernetes"
    files = [f for c in components or (".",) for f in sorted((base / c).rglob("*.yaml"))]
    return [
        doc
        for path in files
        if path.name != "kustomization.yaml"
        for doc in yaml.safe_load_all(path.read_text())
        if isinstance(doc, dict) and "kind" in doc
    ]


def decorated(path: Path, decorator: str) -> Iterator[ast.FunctionDef]:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.FunctionDef):
            names = {ast.unparse(d).split("(")[0].split(".")[0] for d in node.decorator_list}
            if decorator in names:
                yield node


DAGS = {
    function.name: {task.name for task in ast.walk(function) if isinstance(task, ast.FunctionDef)}
    for path in (ROOT / "data_platform/orchestration/airflow/dags").glob("*.py")
    for function in decorated(path, "dag")
}
COMPONENTS = {f.name for f in decorated(ROOT / "ai_platform/ml/pipelines/pipeline.py", "component")}
OBJECTS = {(obj["kind"], obj["metadata"]["name"]) for obj in manifests()}
HELM_RELEASES = set(
    re.findall(r"^\s*(?:release|chart) ([a-z][\w-]*)", (ROOT / "infra/install.sh").read_text(), re.MULTILINE)
)


def diagram(name: str) -> tuple[dict[str, dict], list[dict]]:
    """(nodes by id, edges) of a declarative diagram."""
    spec = yaml.safe_load((SOURCES / f"{name}.kd").read_text())["diagram"]
    nodes: dict[str, dict] = {}

    def walk(container: dict, prefix: str) -> None:
        for node_id, node in container.get("nodes", {}).items():
            nodes[prefix + node_id] = node
        for cluster_id, cluster in container.get("clusters", {}).items():
            walk(cluster, f"{prefix}{cluster_id}.")

    walk(spec, "")
    return nodes, spec["edges"]


def svg_texts(name: str) -> set[str]:
    root = ET.parse(IMAGES / f"{name}.svg").getroot()
    return {element.text.strip() for element in root.iter("{http://www.w3.org/2000/svg}text") if element.text}


def resolves(node_id: str, node: dict) -> bool:
    """The ref exists, and the label says which object it is: by its name, or by the text in `shown_as`."""
    ref, label = node.get("ref", ""), node["name"]
    if ref == "external":
        return node_id in EXTERNAL
    scheme, _, target = ref.partition(":")
    if scheme == "k8s":
        kind, _, name = target.partition("/")
        return (kind, name) in OBJECTS and node.get("shown_as", name).lower() in label.lower()
    if scheme == "helm":
        return target in HELM_RELEASES
    if scheme == "dag":
        dag, _, task = target.partition(".")
        return dag in DAGS and (task in DAGS[dag] if task else node.get("shown_as", dag) in label)
    if scheme == "kfp":
        return target in COMPONENTS and node.get("shown_as", target) in label
    return scheme == "path" and (ROOT / target).exists()


@pytest.mark.parametrize("name", OVERVIEWS)
def test_every_node_refers_to_something_in_the_repository(name: str) -> None:
    nodes, _ = diagram(name)
    broken = {i: n.get("ref") for i, n in nodes.items() if not resolves(i, n)}
    assert not broken


@pytest.mark.parametrize("name", OVERVIEWS)
def test_edges_join_declared_nodes(name: str) -> None:
    nodes, edges = diagram(name)
    assert not [edge for edge in edges if edge["from"] not in nodes or edge["to"] not in nodes]


def test_overviews_cover_every_workload_dag_and_pipeline_step() -> None:
    refs = {node["ref"] for name in OVERVIEWS for node in diagram(name)[0].values()}
    expected = {f"k8s:{kind}/{name}" for kind, name in OBJECTS if kind in WORKLOADS}
    expected |= {f"kfp:{name}" for name in COMPONENTS}
    # A DAG may be shown by one of its tasks.
    shown_dags = {ref.removeprefix("dag:").split(".")[0] for ref in refs if ref.startswith("dag:")}
    assert expected - refs == set()
    assert set(DAGS) - shown_dags == set()


def test_streaming_overview_names_every_topic_the_code_uses() -> None:
    labels = " ".join(node["name"] for node in diagram("streaming_architecture")[0].values())
    topics = (ROOT / "data_platform/streaming/topics.py").read_text()
    used = set(re.findall(r'"(credit\.[\w-]+)"', topics))
    assert used
    assert {topic for topic in used if topic not in labels} == set()
    assert "homecredit.record" in labels


@pytest.mark.parametrize("name", OVERVIEWS)
def test_overview_image_matches_its_source(name: str) -> None:
    nodes, edges = diagram(name)
    labels = [node["name"] for node in nodes.values()]
    labels += [edge["label"] for edge in edges if "label" in edge]
    expected = {line.strip() for label in labels for line in re.split(r"[|\n]", label)}
    assert expected - svg_texts(name) == set(), "run scripts/diagrams/generate.sh"


def arrows(name: str) -> set[tuple[str, str]]:
    """(source, target) titles of the drawn arrows, read from where each arrowhead sits in the SVG."""
    ns = "{http://www.w3.org/2000/svg}"
    groups = list(ET.parse(IMAGES / f"{name}.svg").getroot().iter(f"{ns}g"))
    titles, centres = {}, {}
    for group in (g for g in groups if g.get("class") == "node"):
        node_id = group.findtext(f"{ns}title")
        image = group.find(f".//{ns}image")
        titles[node_id] = group.findtext(f".//{ns}text")
        width, height = (float(image.get(key).removesuffix("px")) for key in ("width", "height"))
        centres[node_id] = (float(image.get("x")) + width / 2, float(image.get("y")) + height / 2)
    found = set()
    for group in (g for g in groups if g.get("class") == "edge"):
        ends = group.findtext(f"{ns}title").split("->")
        for head in group.iter(f"{ns}polygon"):
            points = [tuple(map(float, p.split(","))) for p in head.get("points").split()]
            tip = [sum(axis) / len(points) for axis in zip(*points)]
            target = min(ends, key=lambda end: math.dist(tip, centres[end]))
            source = ends[1 - ends.index(target)]
            found.add((titles[source], titles[target]))
    return found


@pytest.mark.parametrize(
    ("name", "path"),
    [
        ("data_ml_architecture", ["API client", "platform-gateway", "transformer", "predictor"]),
        ("data_ml_architecture", ["transformer", "feast-server", "feast-redis"]),
        ("data_ml_architecture", ["feature-writer", "feast-redis"]),
        ("platform_architecture", ["API client", "platform-gateway", "transformer", "feast-server", "Redis"]),
        ("platform_architecture", ["bureau-merge", "credit.application-features", "feature-writer"]),
        ("platform_architecture", ["kagent agents", "agentgateway", "Bifrost", "credit-llm"]),
        ("platform_architecture", ["Bifrost", "External LLM API"]),
        ("platform_architecture", ["analytics-api", "agentgateway", "semantic-mcp", "ClickHouse"]),
        ("platform_architecture", ["analytics-api", "Metabase"]),
        ("agent_architecture", ["analytics-api", "agent-gateway", "bifrost", "External LLM API"]),
        ("agent_architecture", ["agent-gateway", "semantic-mcp", "ClickHouse"]),
        ("agent_architecture", ["analytics-api", "Metabase"]),
        ("agent_architecture", ["model_monitoring", "ops.drift_reports"]),
        ("agent_architecture", ["rag_policy_ingestion", "rag.document_chunks"]),
        ("agent_architecture", ["credit-review-worker", "agent-gateway", "credit-mcp", "transformer"]),
        ("agent_architecture", ["transformer", "predictor"]),
        ("agent_architecture", ["credit-mcp", "feast-server"]),
        ("agent_architecture", ["credit.risk-alerts", "credit-review-worker", "ops.credit_reviews"]),
        (
            "streaming_architecture",
            ["Loan system", "Debezium", "homecredit.record.*", "bureau-merge", "credit.bureau-features"],
        ),
        ("streaming_architecture", ["credit.bureau-features", "feature-writer", "feast-push", "feast-redis"]),
        ("streaming_architecture", ["bureau-merge", "credit.application-features", "feature-writer"]),
        ("streaming_architecture", ["feast-server", "feast-redis"]),
        ("streaming_architecture", ["bureau-merge", "credit.risk-alerts", "credit-review-worker"]),
        ("streaming_architecture", ["bureau-merge", "credit.dlq"]),
        ("k8s_streaming", ["loan-system-source", "credit-connect", "credit-kafka"]),
        ("k8s_streaming", ["loan-system-source", "source-bureau"]),
    ],
)
def test_arrows_point_from_caller_or_writer(name: str, path: list[str]) -> None:
    drawn = arrows(name)
    for source, target in pairwise(path):
        assert (source, target) in drawn
        assert (target, source) not in drawn


@pytest.mark.parametrize(("name", "components"), DETAILS.items())
def test_detail_image_shows_every_object(name: str, components: tuple[str, ...]) -> None:
    hidden = {"ServiceAccount", "PodDisruptionBudget", "Namespace", "ClusterRole", "ClusterRoleBinding"}
    names = {obj["metadata"]["name"] for obj in manifests(*components) if obj["kind"] not in hidden}
    assert names - svg_texts(name) == set(), "run scripts/diagrams/generate.sh"


@pytest.mark.parametrize("name", [*OVERVIEWS, *DETAILS])
def test_images_are_self_contained(name: str) -> None:
    svg = (IMAGES / f"{name}.svg").read_text()
    links = re.findall(r'xlink:href="([^"]*)"', svg)
    assert links and all(link.startswith("data:image/png;base64,") for link in links)
    assert (IMAGES / f"{name}.png").read_bytes().startswith(b"\x89PNG")
