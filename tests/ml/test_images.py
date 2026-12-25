"""The images cannot be built here; these check what would break them or the pickled model."""

import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def locked(component: str) -> dict[str, str]:
    lock = tomllib.loads((ROOT / f"ai_platform/{component}/uv.lock").read_text())
    return {package["name"]: package.get("version") for package in lock["package"]}


def test_predictor_unpickles_with_the_versions_that_trained_the_model():
    training, serving = locked("ml"), locked("serving")
    for name in (
        "cloudpickle",
        "lightgbm",
        "numpy",
        "optbinning",
        "ortools",
        "pandas",
        "ropwr",
        "scikit-learn",
        "scipy",
        "xgboost",
    ):
        assert training[name] == serving[name], name


@pytest.mark.parametrize("component", ["ml", "serving", "inference", "features"])
def test_dockerfile_copies_existing_files_and_runs_as_non_root(component):
    text = (ROOT / f"ai_platform/{component}/Dockerfile").read_text()
    for sources in re.findall(r"^COPY (?!--from)(.+) \S+$", text, re.MULTILINE):
        for source in sources.split():
            assert (ROOT / source).exists(), source
    assert re.search(r"^USER 10001$", text, re.MULTILINE)
