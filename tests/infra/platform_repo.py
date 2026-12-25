"""Shared helpers: repository files, kustomize renders and CRD -> JSON schema conversion."""

from __future__ import annotations

import functools
import json
import shutil
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra"
CRD_SCHEMAS = Path(__file__).parent / "crd_schemas"
SKIPPED_PARTS = {"manifests", ".terraform", "node_modules", ".venv"}


class Loader(getattr(yaml, "CSafeLoader", yaml.SafeLoader)):
    pass


# Some CRD enums contain a bare "=", which YAML 1.1 tags as a special value.
Loader.add_constructor("tag:yaml.org,2002:value", lambda loader, node: node.value)


def load_all(text: str) -> tuple[dict, ...]:
    return tuple(doc for doc in yaml.load_all(text, Loader=Loader) if doc)


def tool(name: str) -> str:
    path = shutil.which(name)
    assert path, f"{name} must be on PATH (infra/jenkins/install-tools.sh installs it)"
    return path


def versions() -> dict:
    return yaml.safe_load((ROOT / "versions.yaml").read_text())


def files(pattern: str) -> list[Path]:
    """Repository files matching ``pattern``, without the upstream submodule and caches."""
    return sorted(
        path for path in ROOT.rglob(pattern)
        if path.is_file() and not SKIPPED_PARTS & set(path.relative_to(ROOT).parts)
    )  # fmt: skip


def overlays() -> list[Path]:
    """Every kustomization directory of the platform."""
    return [path.parent for path in files("kustomization.yaml")]


@functools.cache
def render(directory: Path) -> str:
    done = subprocess.run(
        [tool("kustomize"), "build", str(directory)], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


@functools.cache
def objects(directory: Path) -> tuple[dict, ...]:
    return load_all(render(directory))


def platform_objects() -> list[dict]:
    """Objects from our own manifests (the upstream Kubeflow overlay is excluded)."""
    base = INFRA / "kubernetes"
    return [
        obj
        for directory in overlays()
        if directory.is_relative_to(base) and "overlays" not in directory.parts
        for obj in objects(directory)
    ]


def strict(schema: object) -> object:
    """Make an OpenAPI v3 structural schema reject unknown fields, as the API server does."""
    if isinstance(schema, list):
        return [strict(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    # oneOf/anyOf branches only state which fields go together; closing them would reject the rest.
    combinators = {"oneOf", "anyOf", "allOf", "not"}
    result = {
        key: value if key in combinators else strict(value)
        for key, value in schema.items()
        if key != "properties"
    }
    if "properties" in schema:
        result["properties"] = {name: strict(value) for name, value in schema["properties"].items()}
        if not schema.get("x-kubernetes-preserve-unknown-fields"):
            result.setdefault("additionalProperties", False)
    if schema.get("x-kubernetes-int-or-string"):
        result.pop("type", None)
        result["anyOf"] = [{"type": "integer"}, {"type": "string"}]
    if schema.get("nullable") and isinstance(result.get("type"), str):
        result["type"] = [result["type"], "null"]
    return result


def write_crd_schemas(documents: object, output: Path, kinds: set[str] | None = None) -> None:
    """Write ``<kind>_<version>.json`` for each served version of each CRD in ``documents``."""
    for crd in documents:
        if not crd or crd.get("kind") != "CustomResourceDefinition":
            continue
        kind = crd["spec"]["names"]["kind"].lower()
        if kinds and kind not in kinds:
            continue
        for version in crd["spec"]["versions"]:
            schema = version.get("schema", {}).get("openAPIV3Schema")
            if schema and version["served"]:
                converted = strict(schema)
                # apiVersion, kind and metadata are implicit in CRD schemas.
                converted.setdefault("properties", {}).update(
                    apiVersion={"type": "string"}, kind={"type": "string"},
                    metadata={"type": "object"},
                )  # fmt: skip
                target = output / f"{kind}_{version['name']}.json"
                target.write_text(json.dumps(converted, separators=(",", ":"), sort_keys=True))
