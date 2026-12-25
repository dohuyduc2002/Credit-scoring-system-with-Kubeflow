"""This test environment must be the software the three images ship."""

import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
COMPONENTS = ("ml", "serving", "inference")


def read(path: str) -> dict:
    return tomllib.loads((ROOT / path).read_text())


def locked(directory: str) -> dict[str, str]:
    packages = read(f"{directory}/uv.lock")["package"]
    # The project itself is the only entry with a virtual source.
    return {p["name"]: p["version"] for p in packages if "virtual" not in p["source"]}


@pytest.mark.parametrize("component", COMPONENTS)
def test_every_shipped_package_is_tested_at_the_same_version(component):
    tested = locked("tests/ml")
    shipped = locked(f"ai_platform/{component}")
    assert {name: tested.get(name) for name in shipped} == shipped


def requirements(directory: str) -> set[tuple[str, str, str]]:
    """(name, extra, version specifier) for each declared dependency and extra."""
    found = set()
    for line in read(f"{directory}/pyproject.toml")["project"]["dependencies"]:
        name, _, rest = line.partition("[")
        if rest:
            extras, _, spec = rest.partition("]")
        else:
            name = name.split("=")[0].split(">")[0]
            extras, spec = "", line[len(name) :]
        found |= {(name, extra, spec) for extra in ["", *extras.split(",")]}
    return found


def test_dependencies_are_the_union_of_the_components_plus_pytest():
    union = set().union(*(requirements(f"ai_platform/{c}") for c in COMPONENTS))
    assert requirements("tests/ml") - union == {("pytest", "", ">=8")}
    assert union <= requirements("tests/ml")
