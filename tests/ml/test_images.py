"""The images cannot be built here; these check what would break them or the pickled model."""

import os
import re
import shutil
import subprocess
import sys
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


@pytest.mark.parametrize("component", ["ml", "serving", "features"])
def test_dockerfile_copies_existing_files_and_runs_as_non_root(component):
    text = (ROOT / f"ai_platform/{component}/Dockerfile").read_text()
    for sources in re.findall(r"^COPY (?!--from)(.+) \S+$", text, re.MULTILINE):
        for source in sources.split():
            assert (ROOT / source).exists(), source
    assert re.search(r"^USER 10001$", text, re.MULTILINE)


def test_the_serving_image_holds_what_its_two_entrypoints_import(tmp_path):
    text = (ROOT / "ai_platform/serving/Dockerfile").read_text()
    for sources, target in re.findall(r"^COPY (?!--from)(.+) (\S+/)$", text, re.MULTILINE):
        for source in sources.split():
            if (ROOT / source).is_dir():
                ignore = shutil.ignore_patterns("__pycache__", ".*")
                shutil.copytree(ROOT / source, tmp_path / target, ignore=ignore, dirs_exist_ok=True)
            else:
                (tmp_path / target).mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / source, tmp_path / target)
    # Without the variables that would have coverage measure this copy as more source.
    env = {k: v for k, v in os.environ.items() if not k.startswith("COV")}
    imports = "import ai_platform.serving.__main__, ai_platform.serving.transformer"
    subprocess.run(
        [sys.executable, "-c", imports],
        cwd=tmp_path,
        env={**env, "PYTHONPATH": str(tmp_path)},
        check=True,
    )
