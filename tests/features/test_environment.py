"""This test environment must run the software the feature image ships."""

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def locked(directory: str) -> dict[str, str]:
    packages = tomllib.loads((ROOT / directory / "uv.lock").read_text())["package"]
    return {p["name"]: p["version"] for p in packages if "virtual" not in p["source"]}


def test_every_shipped_package_is_tested_at_the_same_version():
    tested, shipped = locked("tests/features"), locked("ai_platform/features")
    assert {name: tested.get(name) for name in shipped} == shipped
