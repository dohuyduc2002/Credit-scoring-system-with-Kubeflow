"""No credential is committed: manifests and values refer to Secrets by name."""

from __future__ import annotations

import re

import pytest
import yaml
from platform_repo import INFRA, ROOT, files, load_all, objects, overlays

# Keys whose value would be a credential ...
SENSITIVE = re.compile(r"(password|passwd|secretkey|accesskey|token|api_?key|clientsecret)$", re.I)
# ... unless the value only names where the credential lives.
REFERENCE = re.compile(r"^(\$\{.*\}|\$\(.*\)|\{\{.*\}\}|/.*)?$")
PRIVATE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----|AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{36}|"
    r"hooks\.slack\.com/services/T\w+"
)
SOURCES = ("*.yaml", "*.yml", "*.sh", "*.tf", "*.py", "*.toml", "*Dockerfile*", "Jenkinsfile",
           "Makefile", "*.xml", "*.sql")  # fmt: skip


def literals(node: object, path: str = ""):
    """(path, value) of every sensitive key that holds a literal string."""
    if isinstance(node, dict):
        if isinstance(node.get("name"), str) and SENSITIVE.search(node["name"].replace("_", "")):
            yield from literals({node["name"].replace("_", ""): node.get("value", "")}, path)
        for key, value in node.items():
            # "secretKey"/"keyOf..." next to a Secret name is the key inside that Secret.
            pointer = (
                str(key).startswith("keyOf")
                or ("secretRef" in node and key == "secretKey")
                or (str(key).endswith("SecretKey") and str(key).removesuffix("Key") in node)
            )
            sensitive = SENSITIVE.search(str(key)) and not pointer
            if sensitive and isinstance(value, str) and not REFERENCE.match(value):
                yield f"{path}.{key}", value
            yield from literals(value, f"{path}.{key}")
    elif isinstance(node, list):
        for item in node:
            yield from literals(item, path)


def test_the_scan_detects_literals_and_ignores_references():
    document = yaml.safe_load(
        """
        a: {password: hunter2}
        env:
          - {name: DB_PASSWORD, value: hunter2}
          - name: API_TOKEN
            valueFrom: {secretKeyRef: {name: s, key: token}}
        b: {password: "${PASSWORD:?set}", existingSecret: s, tokenPath: /var/run/token}
        """
    )
    assert [value for _, value in literals(document)] == ["hunter2", "hunter2"]


@pytest.mark.parametrize(
    "path",
    [p for p in [*files("*.yaml"), *files("*.yml")]
     if p.is_relative_to(INFRA) or p.is_relative_to(ROOT / ".github")],
    ids=lambda p: str(p.relative_to(ROOT)),
)  # fmt: skip
def test_yaml_holds_no_credential(path):
    # Terraform templates: drop the %{ ... } control lines, which are not YAML.
    text = "\n".join(line for line in path.read_text().splitlines() if not line.startswith("%{"))
    assert [found for doc in load_all(text) for found in literals(doc)] == []


def test_no_private_keys_or_tokens_anywhere():
    paths = {path for pattern in SOURCES for path in files(pattern)}
    assert len(paths) > 100
    assert [str(p) for p in paths if PRIVATE.search(p.read_text(errors="ignore"))] == []


@pytest.mark.parametrize("directory", overlays(), ids=lambda p: p.relative_to(INFRA).as_posix())
def test_rendered_secrets_carry_no_credential(directory):
    """Includes upstream Kubeflow, whose default passwords the overlay deletes."""
    filled = [
        f"{o['metadata']['name']}.{key}"
        for o in objects(directory)
        if o["kind"] == "Secret"
        for key, value in {**o.get("data", {}), **o.get("stringData", {})}.items()
        if value and SENSITIVE.search(key.replace("-", "").replace("_", ""))
    ]
    assert filled == []
