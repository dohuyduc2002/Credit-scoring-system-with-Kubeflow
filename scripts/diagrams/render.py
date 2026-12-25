"""Run KubeDiagrams once and write the diagram as SVG (icons embedded) and PNG.

KubeDiagrams only lays out top to bottom, so it is asked for Graphviz source, which is turned left to right,
given readable labels here and rendered with `dot`. Run with the interpreter that has KubeDiagrams installed (see generate.sh).
"""

import argparse
import base64
import html
import re
import subprocess
import tempfile
from importlib.metadata import version
from pathlib import Path

import pygraphviz
import yaml

ROOT = Path(__file__).resolve().parents[2]
PNG_DPI = "110"
ICON, CLUSTER_ICON = 68, 34


def check_version() -> None:
    pinned = yaml.safe_load((ROOT / "versions.yaml").read_text())["platform"]["kubediagrams"]
    if version("KubeDiagrams") != pinned:
        raise SystemExit(f"KubeDiagrams {pinned} is required, found {version('KubeDiagrams')}")


def table(image: str, lines: list[str], size: int) -> str:
    """An HTML-like Graphviz label: the icon above (or, for clusters, beside) its text."""
    title, *rest = [html.escape(line) for line in lines]
    text = f'<font point-size="17">{title}</font>' + "".join(
        f'<br/><font point-size="14" color="#5F6B7A">{line}</font>' for line in rest
    )
    icon = f'<td fixedsize="true" width="{size}" height="{size}"><img src="{image}" scale="true"/></td>'
    rows = f"<tr>{icon}<td>{text}</td></tr>" if size < ICON else f"<tr>{icon}</tr><tr><td>{text}</td></tr>"
    return f'<<table border="0" cellborder="0" cellspacing="2">{rows}</table>>'


def text_of(label: str) -> str:
    """The name KubeDiagrams was given: it only ever inserts line breaks to wrap long labels."""
    text = re.sub(r"<[^>]+>", "", label) if label.startswith("<") else label
    return text.replace("\\n", "").replace("\n", "").strip()


def drop_policy_labels(graph: pygraphviz.AGraph) -> None:
    """A NetworkPolicy peer is drawn as an "ingress" and an "egress" edge whose labels cover the nodes.

    Keep one unlabelled arrow per pair; the ports are on the Service edges.
    """
    seen = set()
    for edge in graph.edges():
        ends = [
            e for e in ("headlabel", "taillabel") if (edge.attr[e] or "").startswith(("ingress", "egress"))
        ]
        if not ends:
            continue
        for end in ends:
            edge.attr[end] = ""
        if tuple(edge) in seen:
            edge.attr["style"] = "invis"
        seen.add(tuple(edge))


def restyle(source: Path, show_kind: bool) -> str:
    graph = pygraphviz.AGraph(str(source))
    graph.graph_attr.update(
        rankdir="LR",
        splines="spline",
        nodesep="0.3",
        ranksep="0.7",
        pad="0.2",
        newrank="true",
        bgcolor="white",
    )
    graph.graph_attr.pop("bb", None)

    def restyle_clusters(subgraphs: list) -> None:
        for subgraph in subgraphs:
            label = subgraph.graph_attr["label"]
            if label:
                image = re.search(r'img src="([^"]+)"', label)
                subgraph.graph_attr["label"] = (
                    table(image[1], [text_of(label)], CLUSTER_ICON) if image else text_of(label)
                )
            subgraph.graph_attr.update(fontsize="19", margin="14", labeljust="l")
            restyle_clusters(subgraph.subgraphs())

    restyle_clusters(graph.subgraphs())
    for node in graph.nodes():
        lines = text_of(node.attr["label"]).split("|")
        tooltip = node.attr["tooltip"]
        kind = re.match(r"kind: (\w+)", tooltip or "")
        if show_kind and kind:
            name = re.search(r"name: (\S+)", tooltip.replace("\\n", "\n"))
            lines = [name[1], kind[1]]
        node.attr["label"] = table(node.attr["image"], lines, ICON)
        node.attr.update(shape="none", fixedsize="false", width="0", height="0", margin="0.02", image="")
    drop_policy_labels(graph)
    for edge in graph.edges():
        label = edge.attr["xlabel"] or edge.attr["label"]
        # `diagrams` overwrites `dir`, so declarative edges ask for a reversed arrowhead with `arrow: back`.
        if edge.attr["arrow"] == "back":
            edge.attr["dir"] = "back"
        edge.attr.update(label=label or "", xlabel="", fontsize="14", fontname="Sans-Serif", penwidth="1.4")
    text = graph.to_string()
    # Node ids are random UUIDs: number them so that unchanged input gives an unchanged SVG.
    ids = dict.fromkeys(re.findall(r"\b[0-9a-f]{32}\b", text))
    for number, uid in enumerate(ids):
        text = text.replace(uid, f"n{number}")
    return text


def embed_icons(svg: str) -> str:
    def data_uri(match: re.Match[str]) -> str:
        payload = base64.b64encode(Path(match[1]).read_bytes()).decode("ascii")
        return f'xlink:href="data:image/png;base64,{payload}"'

    return re.sub(r'xlink:href="(/[^"]+\.png)"', data_uri, svg)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="output path without extension")
    parser.add_argument("config", type=Path, help="KubeDiagrams configuration or declarative diagram")
    parser.add_argument("manifests", nargs="+", help="manifest files")
    parser.add_argument("--show-kind", action="store_true", help="add the resource kind to labels")
    args = parser.parse_args()
    check_version()

    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "diagram.dot"
        subprocess.run(
            ["kube-diagrams", "-c", str(args.config), "-o", str(source), *args.manifests],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        source.write_text(restyle(source, args.show_kind))
        svg, png = args.output.with_suffix(".svg"), args.output.with_suffix(".png")
        subprocess.run(["dot", "-Tsvg", str(source), "-o", str(svg)], cwd=ROOT, check=True)
        subprocess.run(
            ["dot", "-Tpng", f"-Gdpi={PNG_DPI}", str(source), "-o", str(png)], cwd=ROOT, check=True
        )
        svg.write_text(embed_icons(svg.read_text()))


if __name__ == "__main__":
    main()
